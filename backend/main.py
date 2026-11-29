"""FastAPI backend: SSE stream of assurance events & KPIs + scenario control proxy."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import threading
import time
from collections import deque
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, StreamingResponse
from pydantic import BaseModel

from adapters.memory_io import InMemoryBus
from aggregate.main import step_memory as aggregate_step
from core.baseline import BaselineDetector
from core.config import Config
from core.join import CorrelationEngine
from core.kpis import KpiAggregator
from core.session_state import SessionStateManager
from correlate.main import step_memory as correlate_step
from diagnose.main import step_memory as diagnose_step
from dispatcher.main import DispatcherEngine
from generator.scenarios import ScenarioName, build_sessions, generate_timeline

logger = logging.getLogger(__name__)

app = FastAPI(title="FirstTry Operations Backend")
cfg = Config.from_env()

_state_lock = threading.Lock()
_sessions: dict[str, dict[str, Any]] = {}
_baseline_sessions: dict[str, dict[str, Any]] = {}
_kpis: list[dict[str, Any]] = []
_tickets: list[dict[str, Any]] = []
_event_log: deque[dict[str, Any]] = deque(maxlen=500)
_subscribers: list[tuple[asyncio.AbstractEventLoop, asyncio.Queue]] = []

_demo_bus = InMemoryBus()
_demo_corr = CorrelationEngine(cfg)
_demo_diag = SessionStateManager(cfg)
_demo_agg = KpiAggregator(window_s=cfg.kpi_window_s)
_demo_disp = DispatcherEngine()
# Independent NOC baseline detector fed strictly from raw EVSE telemetry (never from FirstTry output)
baseline_noc = BaselineDetector(threshold_kw=cfg.baseline_x_kw, duration_s=cfg.baseline_y_s)
_demo_run_counter = 0
_demo_last_sim_ts = 0.0


def _start_kafka_consumer_if_needed() -> None:
    if os.environ.get("FIRSTTRY_BACKEND_MODE", "demo") != "kafka":
        return

    def _consume() -> None:
        from adapters.kafka_io import build_consumer
        from core.schemas import decode_json_bytes

        consumer = build_consumer(
            f"{cfg.group_prefix}_backend_sse",
            [cfg.topic_assurance, cfg.topic_kpis, cfg.topic_evse_raw],
            auto_offset_reset="latest",
        )
        try:
            while True:
                msg = consumer.poll(timeout=1.0)
                if msg is None:
                    continue
                if msg.error():
                    logger.error("SSE consumer error: %s", msg.error())
                    continue
                data = decode_json_bytes(msg.value())
                if msg.topic() == cfg.topic_evse_raw:
                    sess_id = f"{data['connector_id']}|{data['transaction_id']}"
                    would_disp = baseline_noc.update(sess_id, float(data["delivered_kw"]), time.time())
                    entry = {
                        "session_id": sess_id,
                        "connector_id": data["connector_id"],
                        "delivered_kw": data["delivered_kw"],
                        "would_dispatch": would_disp,
                        "threshold_kw": cfg.baseline_x_kw,
                        "duration_s": cfg.baseline_y_s,
                    }
                    with _state_lock:
                        _baseline_sessions[sess_id] = entry
                elif msg.topic() == cfg.topic_assurance:
                    with _state_lock:
                        _sessions[data["session_id"]] = data
                    _broadcast("assurance", data)
                elif msg.topic() == cfg.topic_kpis:
                    with _state_lock:
                        _kpis.append(data)
                    _broadcast("kpi", data)
                consumer.commit(message=msg, asynchronous=False)
        finally:
            consumer.close()

    threading.Thread(target=_consume, daemon=True).start()


@app.on_event("startup")
def _on_startup() -> None:
    _start_kafka_consumer_if_needed()


class ScenarioReq(BaseModel):
    scenario: str = ScenarioName.VEHICLE_LIMITED.value
    sessions: int = 1
    duration_s: float = 12.0


def _broadcast(kind: str, payload: dict[str, Any]) -> None:
    item = {"kind": kind, "data": payload}
    _event_log.append(item)
    for loop, q in list(_subscribers):
        def _put(queue=q, msg=item) -> None:
            try:
                queue.put_nowait(msg)
            except asyncio.QueueFull:
                pass
        try:
            loop.call_soon_threadsafe(_put)
        except RuntimeError:
            pass


@app.get("/")
def index():
    html_path = Path(__file__).resolve().parent.parent / "frontend" / "index.html"
    if not html_path.exists():
        raise HTTPException(status_code=404, detail="frontend/index.html not found")
    return FileResponse(html_path)


@app.get("/sessions")
def get_sessions() -> dict[str, Any]:
    with _state_lock:
        return {"sessions": list(_sessions.values()), "tickets": list(_tickets)}


@app.get("/baseline_sessions")
def get_baseline_sessions() -> dict[str, Any]:
    with _state_lock:
        return {
            "sessions": list(_baseline_sessions.values()),
            "rule": f"delivered_kw < {cfg.baseline_x_kw} kW for {cfg.baseline_y_s} s",
        }


@app.get("/kpis")
def get_kpis() -> dict[str, Any]:
    with _state_lock:
        return {"kpis": list(_kpis[-20:]), "synthetic": True}


@app.post("/scenario")
def trigger_scenario(req: ScenarioReq) -> dict[str, Any]:
    mode = os.environ.get("FIRSTTRY_BACKEND_MODE", "demo")
    if mode == "kafka":
        import requests
        resp = requests.post(
            f"{cfg.generator_control_url}/scenario",
            json=req.model_dump(),
            timeout=5.0,
        )
        resp.raise_for_status()
        return resp.json()

    # In-process demo pipeline (exercises the real pure-core pipeline on InMemoryBus)
    global _demo_run_counter, _demo_last_sim_ts
    with _state_lock:
        _demo_run_counter += 1
        tx_prefix = f"demo-{_demo_run_counter}"
        start_ts = max(time.time(), _demo_last_sim_ts + 1.0)
        _demo_last_sim_ts = start_ts + req.duration_s + 2.0

    def _run() -> None:
        # Capture counter value for this run (avoid closure over mutable global)
        run_seed = 42 + _demo_run_counter
        sc = ScenarioName(req.scenario)
        specs = build_sessions(num_sessions=req.sessions, scenario=sc, seed=run_seed, tx_prefix=tx_prefix)
        timeline = generate_timeline(sessions=specs, start_ts=start_ts, duration_s=req.duration_s, interval_s=1.0, clock_skew_s=0.75)
        for tick in timeline:
            sim_now = tick.tick_time
            with _state_lock:
                for k, p in tick.vehicle_events:
                    _demo_bus.publish(cfg.topic_vehicle_raw, k, p, timestamp=sim_now)
                for k, p in tick.evse_events:
                    _demo_bus.publish(cfg.topic_evse_raw, k, p, timestamp=sim_now)
                    sess_id = f"{p['connector_id']}|{p['transaction_id']}"
                    would_disp = baseline_noc.update(sess_id, float(p["delivered_kw"]), sim_now)
                    _baseline_sessions[sess_id] = {
                        "session_id": sess_id,
                        "connector_id": p["connector_id"],
                        "delivered_kw": p["delivered_kw"],
                        "would_dispatch": would_disp,
                        "threshold_kw": cfg.baseline_x_kw,
                        "duration_s": cfg.baseline_y_s,
                    }
                correlate_step(_demo_bus, _demo_corr, cfg, sim_now)
                diagnose_step(_demo_bus, _demo_diag, cfg, sim_now)
                # drain (not peek) so messages are not double-broadcast on next tick
                new_assurance = _demo_bus.drain(cfg.topic_assurance)
                for msg in new_assurance:
                    ev = msg.value
                    _sessions[ev["session_id"]] = ev
                    recs = _demo_disp.process_event(ev, sim_now)
                    for r in recs:
                        if r.kind == "ticket":
                            _tickets.append({"session_id": r.session_id, "diagnosis": r.diagnosis, "event_id": r.event_id})
                            _broadcast("ticket", {"session_id": r.session_id, "diagnosis": r.diagnosis, "event_id": r.event_id})
                    _broadcast("assurance", ev)
                # re-publish so aggregate_step can drain it
                for msg in new_assurance:
                    _demo_bus.publish(cfg.topic_assurance, msg.key, msg.value, timestamp=sim_now)
                aggregate_step(_demo_bus, _demo_agg, cfg, sim_now)
                for kpi_msg in _demo_bus.drain(cfg.topic_kpis):
                    _kpis.append(kpi_msg.value)
                    _broadcast("kpi", kpi_msg.value)
            time.sleep(0.35)

        # Flush remaining open KPI windows (does NOT close them so they re-accumulate correctly)
        with _state_lock:
            for kpi in _demo_agg.flush_all():
                kd = kpi.to_dict()
                _kpis.append(kd)
                _broadcast("kpi", kd)

    threading.Thread(target=_run, daemon=True).start()
    return {"accepted": True, "mode": "demo", "scenario": req.scenario, "tx_prefix": tx_prefix}


@app.get("/events")
async def sse_events():
    loop = asyncio.get_running_loop()
    q: asyncio.Queue = asyncio.Queue(maxsize=200)
    sub = (loop, q)
    _subscribers.append(sub)

    async def _gen():
        try:
            for item in list(_event_log)[-25:]:
                yield f"data: {json.dumps(item)}\n\n"
            while True:
                item = await q.get()
                yield f"data: {json.dumps(item)}\n\n"
        finally:
            if sub in _subscribers:
                _subscribers.remove(sub)

    return StreamingResponse(_gen(), media_type="text/event-stream")
