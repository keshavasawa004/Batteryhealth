"""Generator CLI and optional HTTP control server for live scenario injection."""

from __future__ import annotations

import argparse
import sys
import threading
import time
import uuid
from pathlib import Path
from typing import Any

_ROOT = str(Path(__file__).resolve().parent.parent)
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

from core.config import Config
from generator.scenarios import ScenarioName, build_sessions, generate_timeline


def run_once(
    *,
    scenario: str,
    num_sessions: int,
    duration_s: float,
    interval_s: float,
    seed: int,
    mode: str,
    realtime: bool = False,
    tx_prefix: str | None = None,
    clock_skew_s: float = 0.75,
) -> dict[str, int]:
    cfg = Config.from_env()
    effective_tx_prefix = tx_prefix or f"tx-{int(time.time())}-{uuid.uuid4().hex[:6]}"
    sessions = build_sessions(
        num_sessions=num_sessions,
        scenario=scenario,
        seed=seed,
        tx_prefix=effective_tx_prefix,
    )
    start_ts = time.time()
    timeline = generate_timeline(
        sessions=sessions,
        start_ts=start_ts,
        duration_s=duration_s,
        interval_s=interval_s,
        seed=seed,
        clock_skew_s=clock_skew_s,
    )

    v_count = 0
    e_count = 0

    if mode == "kafka":
        from adapters.kafka_io import build_producer, produce_json

        producer = build_producer()
        for idx, tick in enumerate(timeline):
            for key, payload in tick.vehicle_events:
                produce_json(producer, cfg.topic_vehicle_raw, key, payload)
                v_count += 1
            for key, payload in tick.evse_events:
                produce_json(producer, cfg.topic_evse_raw, key, payload)
                e_count += 1
            producer.flush(5.0)
            if realtime and idx + 1 < len(timeline):
                time.sleep(interval_s)
        producer.flush(10.0)
    else:
        from adapters.memory_io import InMemoryBus

        bus = InMemoryBus()
        for tick in timeline:
            for key, payload in tick.vehicle_events:
                bus.publish(cfg.topic_vehicle_raw, key, payload, timestamp=tick.tick_time)
                v_count += 1
            for key, payload in tick.evse_events:
                bus.publish(cfg.topic_evse_raw, key, payload, timestamp=tick.tick_time)
                e_count += 1

    return {"vehicle_events": v_count, "evse_events": e_count, "sessions": len(sessions)}


def serve_http(port: int, mode: str) -> None:
    import uvicorn
    from fastapi import FastAPI
    from pydantic import BaseModel

    app = FastAPI(title="FirstTry Generator Control")
    lock = threading.Lock()
    counter = {"run": 0}

    class ScenarioRequest(BaseModel):
        scenario: str = ScenarioName.VEHICLE_LIMITED.value
        sessions: int = 1
        duration_s: float = 15.0
        interval_s: float = 1.0
        seed: int = 42
        realtime: bool = True

    @app.get("/health")
    def health() -> dict[str, Any]:
        return {"status": "ok", "mode": mode}

    @app.post("/scenario")
    def trigger(req: ScenarioRequest) -> dict[str, Any]:
        with lock:
            counter["run"] += 1
            tx_prefix = f"tx-{counter['run']}"

        def _bg() -> None:
            run_once(
                scenario=req.scenario,
                num_sessions=req.sessions,
                duration_s=req.duration_s,
                interval_s=req.interval_s,
                seed=req.seed,
                mode=mode,
                realtime=req.realtime,
                tx_prefix=tx_prefix,
            )

        threading.Thread(target=_bg, daemon=True).start()
        return {"accepted": True, "scenario": req.scenario, "tx_prefix": tx_prefix}

    uvicorn.run(app, host="0.0.0.0", port=port)


def main() -> None:
    parser = argparse.ArgumentParser(description="FirstTry synthetic telemetry generator")
    parser.add_argument("--scenario", default="vehicle_limited", choices=[s.value for s in ScenarioName])
    parser.add_argument("--sessions", type=int, default=1)
    parser.add_argument("--duration", type=float, default=15.0)
    parser.add_argument("--interval", type=float, default=1.0)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--mode", choices=["memory", "kafka"], default="kafka")
    parser.add_argument("--realtime", action="store_true")
    parser.add_argument("--http-port", type=int, default=0, help="If >0, run HTTP control server instead of one-shot")
    args = parser.parse_args()

    if args.http_port > 0:
        serve_http(args.http_port, args.mode)
    else:
        summary = run_once(
            scenario=args.scenario,
            num_sessions=args.sessions,
            duration_s=args.duration,
            interval_s=args.interval,
            seed=args.seed,
            mode=args.mode,
            realtime=args.realtime,
        )
        print(f"Generated: {summary}")


if __name__ == "__main__":
    main()
