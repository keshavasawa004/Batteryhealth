"""Load test runner for 10, 100, 500, and 1000 concurrent synthetic sessions."""

from __future__ import annotations

import time
from dataclasses import dataclass

from adapters.memory_io import InMemoryBus
from core.config import Config
from core.join import CorrelationEngine
from core.kpis import KpiAggregator
from core.session_state import SessionStateManager
from correlate.main import step_memory as correlate_step
from diagnose.main import step_memory as diagnose_step
from generator.scenarios import ScenarioName, build_sessions, generate_timeline


@dataclass
class LoadTierResult:
    sessions: int
    total_raw_events: int
    correlated_events: int
    assurance_events: int
    elapsed_s: float
    events_per_s: float
    p50_tick_ms: float
    p95_tick_ms: float
    duplicate_outcomes: int
    errors: int


def run_tier(num_sessions: int, duration_s: float = 10.0) -> LoadTierResult:
    cfg = Config()
    bus = InMemoryBus()
    corr = CorrelationEngine(cfg)
    diag = SessionStateManager(cfg)

    sessions = build_sessions(num_sessions=num_sessions, scenario=ScenarioName.MIXED, seed=42)
    start_ts = 1_700_000_000.0
    timeline = generate_timeline(
        sessions=sessions,
        start_ts=start_ts,
        duration_s=duration_s,
        interval_s=1.0,
        seed=42,
    )

    total_raw = 0
    corr_count = 0
    assurance_ids: list[str] = []
    tick_latencies_ms: list[float] = []

    t_start = time.perf_counter()
    for tick in timeline:
        t0 = time.perf_counter()
        for k, p in tick.vehicle_events:
            bus.publish(cfg.topic_vehicle_raw, k, p, timestamp=tick.tick_time)
            total_raw += 1
        for k, p in tick.evse_events:
            bus.publish(cfg.topic_evse_raw, k, p, timestamp=tick.tick_time)
            total_raw += 1

        correlate_step(bus, corr, cfg, tick.tick_time)
        corr_count += bus.count(cfg.topic_correlated)
        diagnose_step(bus, diag, cfg, tick.tick_time)
        for msg in bus.drain(cfg.topic_assurance):
            assurance_ids.append(msg.value["event_id"])
        tick_latencies_ms.append((time.perf_counter() - t0) * 1000.0)

    elapsed = max(1e-6, time.perf_counter() - t_start)
    sorted_lat = sorted(tick_latencies_ms)
    p50 = sorted_lat[len(sorted_lat) // 2]
    p95 = sorted_lat[min(len(sorted_lat) - 1, int(0.95 * len(sorted_lat)))]
    dup_outcomes = len(assurance_ids) - len(set(assurance_ids))
    # Intentional OUT_OF_ORDER events in MIXED are expected to produce OUT_OF_ORDER DLQ records.
    dlq_msgs = bus.drain(cfg.topic_dlq)
    errors = sum(1 for m in dlq_msgs if m.value.get("error_type") != "OUT_OF_ORDER")

    return LoadTierResult(
        sessions=num_sessions,
        total_raw_events=total_raw,
        correlated_events=corr_count,
        assurance_events=len(assurance_ids),
        elapsed_s=round(elapsed, 4),
        events_per_s=round(total_raw / elapsed, 1),
        p50_tick_ms=round(p50, 2),
        p95_tick_ms=round(p95, 2),
        duplicate_outcomes=dup_outcomes,
        errors=errors,
    )


def main() -> None:
    print("\n=== SYNTHETIC In-Memory Pipeline Load Test ===")
    print(f"{'Sessions':>8} | {'RawEv':>8} | {'CorrEv':>8} | {'Assure':>7} | {'Elapsed(s)':>10} | {'Ev/s':>10} | {'P50(ms)':>8} | {'P95(ms)':>8} | {'Dups':>5} | {'DLQ':>5}")
    print("-" * 102)
    for n in (10, 100, 500, 1000):
        r = run_tier(n)
        print(
            f"{r.sessions:>8} | {r.total_raw_events:>8} | {r.correlated_events:>8} | {r.assurance_events:>7} | "
            f"{r.elapsed_s:>10.4f} | {r.events_per_s:>10.1f} | {r.p50_tick_ms:>8.2f} | {r.p95_tick_ms:>8.2f} | "
            f"{r.duplicate_outcomes:>5} | {r.errors:>5}"
        )


if __name__ == "__main__":
    main()
