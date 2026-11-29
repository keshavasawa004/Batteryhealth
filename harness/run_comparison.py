"""Baseline vs FirstTry comparison harness on identical synthetic fixtures."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from adapters.memory_io import InMemoryBus
from core.baseline import BaselineDetector
from core.config import Config
from core.join import CorrelationEngine
from core.kpis import KpiAggregator
from core.schemas import AssuranceEvent
from core.session_state import SessionStateManager
from correlate.main import step_memory as correlate_step
from diagnose.main import step_memory as diagnose_step
from generator.scenarios import ScenarioName, build_sessions, generate_timeline


@dataclass
class ScenarioMetrics:
    scenario: str
    sessions: int
    baseline_dispatches: int
    baseline_false_dispatches: int
    baseline_missed_stale: int
    firsttry_dispatches: int
    firsttry_false_dispatches: int
    firsttry_abstained_unknown: int
    firsttry_avg_diag_s: float | None
    baseline_avg_diag_s: float | None


def run_fixture(
    *,
    scenario: ScenarioName,
    num_sessions: int = 5,
    duration_s: float = 20.0,
    seed: int = 42,
    baseline_x_kw: float = 50.0,
    baseline_y_s: float = 5.0,
    clock_skew_s: float = 0.75,
) -> ScenarioMetrics:
    cfg = Config(baseline_x_kw=baseline_x_kw, baseline_y_s=baseline_y_s)
    bus = InMemoryBus()
    corr_engine = CorrelationEngine(cfg)
    diag_mgr = SessionStateManager(cfg)
    baseline = BaselineDetector(threshold_kw=baseline_x_kw, duration_s=baseline_y_s)

    start_ts = 1_700_000_000.0
    sessions = build_sessions(num_sessions=num_sessions, scenario=scenario, seed=seed)
    timeline = generate_timeline(
        sessions=sessions,
        start_ts=start_ts,
        duration_s=duration_s,
        interval_s=1.0,
        seed=seed,
        clock_skew_s=clock_skew_s,
    )

    baseline_alerted: set[str] = set()
    baseline_times: dict[str, float] = {}
    firsttry_events: dict[str, list[AssuranceEvent]] = {}

    for tick in timeline:
        for key, payload in tick.vehicle_events:
            bus.publish(cfg.topic_vehicle_raw, key, payload, timestamp=tick.tick_time)
        for key, payload in tick.evse_events:
            bus.publish(cfg.topic_evse_raw, key, payload, timestamp=tick.tick_time)
            sess_id = f"{payload['connector_id']}|{payload['transaction_id']}"
            if baseline.update(sess_id, payload["delivered_kw"], tick.tick_time):
                baseline_alerted.add(sess_id)
                if sess_id not in baseline_times:
                    baseline_times[sess_id] = tick.tick_time - start_ts

        correlate_step(bus, corr_engine, cfg, tick.tick_time)
        diagnose_step(bus, diag_mgr, cfg, tick.tick_time)

        for msg in bus.drain(cfg.topic_assurance):
            d = msg.value
            ev = AssuranceEvent(
                event_id=d["event_id"],
                session_id=d["session_id"],
                attempt_id=d["attempt_id"],
                revision=d["revision"],
                site_id=d["site_id"],
                vehicle_id=d["vehicle_id"],
                connector_id=d["connector_id"],
                diagnosis=d["diagnosis"],
                confidence=d["confidence"],
                offered_kw=d["offered_kw"],
                requested_kw=d["requested_kw"],
                delivered_kw=d["delivered_kw"],
                recommended_action=d["recommended_action"],
                evidence_status=d["evidence_status"],
                baseline_would_dispatch=d["baseline_would_dispatch"],
                event_time=d["event_time"],
                emitted_at=d["emitted_at"],
            )
            firsttry_events.setdefault(ev.session_id, []).append(ev)

    ft_dispatches = 0
    ft_false_dispatches = 0
    ft_unknown = 0
    ft_diag_times: list[float] = []
    b_dispatches = 0
    b_false = 0
    b_missed_stale = 0

    for spec in sessions:
        sess_id = f"{spec.connector_id}|{spec.transaction_id}"
        if spec.expected_stale:
            b_missed_stale += 1
        if sess_id in baseline_alerted:
            b_dispatches += 1
            if not spec.expected_dispatch:
                b_false += 1

        evs = firsttry_events.get(sess_id, [])
        if evs:
            final_ev = evs[-1]
            if final_ev.recommended_action == "DISPATCH_TECHNICIAN":
                ft_dispatches += 1
                if not spec.expected_dispatch:
                    ft_false_dispatches += 1
            if final_ev.diagnosis == "UNKNOWN":
                ft_unknown += 1
            from core.schemas import parse_iso_utc
            ft_diag_times.append(max(0.0, parse_iso_utc(evs[0].emitted_at) - start_ts))

    return ScenarioMetrics(
        scenario=scenario.value,
        sessions=num_sessions,
        baseline_dispatches=b_dispatches,
        baseline_false_dispatches=b_false,
        baseline_missed_stale=b_missed_stale,
        firsttry_dispatches=ft_dispatches,
        firsttry_false_dispatches=ft_false_dispatches,
        firsttry_abstained_unknown=ft_unknown,
        firsttry_avg_diag_s=round(sum(ft_diag_times) / len(ft_diag_times), 2) if ft_diag_times else None,
        baseline_avg_diag_s=round(sum(baseline_times.values()) / len(baseline_times), 2) if baseline_times else None,
    )


def run_all_and_print() -> dict[str, Any]:
    scenarios = [
        ScenarioName.HEALTHY,
        ScenarioName.VEHICLE_LIMITED,
        ScenarioName.VEHICLE_LIMITED_LOW,
        ScenarioName.VEHICLE_LIMITED_TAPER,
        ScenarioName.DELIVERY_LOSS,
        ScenarioName.DELIVERY_LOSS_PARTIAL,
        ScenarioName.SUPPLY_LIMITED,
        ScenarioName.STALE_VEHICLE,
        ScenarioName.STALE_EVSE,
        ScenarioName.CONFLICTING,
    ]
    rows = [run_fixture(scenario=sc, num_sessions=5) for sc in scenarios]

    print("\n=== SYNTHETIC Comparison: Conventional NOC Baseline (X=50 kW, Y=5 s) vs FirstTry ===")
    header = (
        f"{'Scenario (SYNTHETIC)':<22} | {'Sess':>4} | {'NOC Disp':>8} | {'NOC False':>9} | "
        f"{'NOC MissStale':>13} | {'FT Disp':>7} | {'FT False':>8} | {'FT Unknown':>10} | {'FT Diag(s)':>10}"
    )
    print(header)
    print("-" * len(header))
    for r in rows:
        diag_str = f"{r.firsttry_avg_diag_s:.2f}" if r.firsttry_avg_diag_s is not None else "-"
        print(
            f"{r.scenario:<22} | {r.sessions:>4} | {r.baseline_dispatches:>8} | {r.baseline_false_dispatches:>9} | "
            f"{r.baseline_missed_stale:>13} | {r.firsttry_dispatches:>7} | {r.firsttry_false_dispatches:>8} | "
            f"{r.firsttry_abstained_unknown:>10} | {diag_str:>10}"
        )

    print("\n=== SYNTHETIC Overlapping Threshold Sweep (X=5..120 kW, step 5: vehicle_limited_low 120/12/11 + delivery_loss_partial 120/100/60) ===")
    print(f"{'Baseline X (kW)':>15} | {'NOC False (VLL)':>15} | {'NOC Missed (DLP)':>16} | {'NOC Total Err':>13} | {'FT Total Err':>12}")
    print("-" * 82)
    sweep = []
    for x_kw in range(5, 125, 5):
        vll = run_fixture(scenario=ScenarioName.VEHICLE_LIMITED_LOW, num_sessions=5, baseline_x_kw=float(x_kw))
        dlp = run_fixture(scenario=ScenarioName.DELIVERY_LOSS_PARTIAL, num_sessions=5, baseline_x_kw=float(x_kw))
        noc_missed = 5 - dlp.baseline_dispatches
        noc_err = vll.baseline_false_dispatches + noc_missed
        ft_err = vll.firsttry_false_dispatches + (5 - dlp.firsttry_dispatches)
        sweep.append((float(x_kw), vll.baseline_false_dispatches, noc_missed, noc_err, ft_err))
        print(f"{x_kw:>15.1f} | {vll.baseline_false_dispatches:>15} | {noc_missed:>16} | {noc_err:>13} | {ft_err:>12}")

    return {"rows": rows, "sweep": sweep}


if __name__ == "__main__":
    run_all_and_print()
