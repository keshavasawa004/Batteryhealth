"""60-second tumbling-window KPI aggregator per site (pure Python, no Kafka imports)."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any

from core.rules import creates_ticket
from core.schemas import AssuranceEvent, format_iso_utc, parse_iso_utc


@dataclass(frozen=True)
class KpiWindow:
    site_id: str
    window_start: str
    window_end: str
    completed: int
    healthy: int
    vehicle_limited: int
    delivery_loss: int
    supply_limited: int
    unknown: int
    false_dispatches_avoided: int
    avg_diagnosis_latency_ms: float
    first_attempt_success_rate: float
    synthetic: bool = True

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class KpiAggregator:
    """Tumbling window aggregator keyed by (site_id, window_start_epoch).

    Attributes events to windows by event_time, closes windows using processing time `now`,
    and deduplicates terminal outcomes by (session_id, attempt_id) keeping the highest revision.
    """

    def __init__(self, window_s: float = 60.0, grace_s: float = 15.0) -> None:
        if window_s <= 0:
            raise ValueError("window_s must be > 0")
        if grace_s < 0:
            raise ValueError("grace_s must be >= 0")
        self.window_s = window_s
        self.grace_s = grace_s
        # (site_id, window_start_epoch) -> dict[(session_id, attempt_id), AssuranceEvent]
        self._buckets: dict[tuple[str, float], dict[tuple[str, int], AssuranceEvent]] = {}
        self._grace_buckets: dict[tuple[str, float], dict[tuple[str, int], AssuranceEvent]] = {}
        self._closed: set[tuple[str, float]] = set()
        self._last_flush_now: float = 0.0
        self.total_late_dropped: int = 0

    def add(self, event: AssuranceEvent) -> None:
        ev_ts = parse_iso_utc(event.event_time, "event_time")
        win_start = float(int(ev_ts // self.window_s) * self.window_s)
        win_end = win_start + self.window_s
        key = (event.site_id, win_start)
        sess_key = (event.session_id, event.attempt_id)

        if key in self._closed or win_end <= self._last_flush_now:
            em_ts = parse_iso_utc(event.emitted_at, "emitted_at")
            if em_ts - win_end <= self.grace_s:
                bucket = self._grace_buckets.setdefault(key, {})
                existing = bucket.get(sess_key)
                if existing is None or event.revision >= existing.revision:
                    bucket[sess_key] = event
            else:
                self.total_late_dropped += 1
            return

        bucket = self._buckets.setdefault(key, {})
        existing = bucket.get(sess_key)
        if existing is None or event.revision >= existing.revision:
            bucket[sess_key] = event

    def flush_closed(self, now: float) -> list[KpiWindow]:
        """Close and emit all windows whose window_end <= now, plus expired grace buckets."""
        self._last_flush_now = max(self._last_flush_now, now)
        ready_keys = [
            key for key in self._buckets if key[1] + self.window_s <= now
        ]
        ready_keys.sort(key=lambda k: (k[1], k[0]))
        out: list[KpiWindow] = []
        for key in ready_keys:
            bucket = self._buckets.pop(key)
            self._closed.add(key)
            out.append(self._summarize(key[0], key[1], bucket))

        grace_keys = [
            key for key in self._grace_buckets if key[1] + self.window_s + self.grace_s <= now
        ]
        grace_keys.sort(key=lambda k: (k[1], k[0]))
        for key in grace_keys:
            bucket = self._grace_buckets.pop(key)
            self._closed.add(key)
            out.append(self._summarize(key[0], key[1], bucket))

        # Bound closed-window memory to ~24 hours of windows
        if len(self._closed) > 2000:
            cutoff = now - 86_400.0
            self._closed = {k for k in self._closed if k[1] > cutoff}
        return out

    def flush_all(self) -> list[KpiWindow]:
        """Force-emit all open buckets (useful at end of fixture/batch runs).

        Does NOT add to self._closed so the same window can be re-aggregated if
        more events arrive after a forced flush (e.g., the backend scenario endpoint
        calls flush_all after each demo run while the aggregator keeps running).
        """
        keys = sorted(self._buckets.keys(), key=lambda k: (k[1], k[0]))
        out: list[KpiWindow] = []
        for key in keys:
            bucket = self._buckets.pop(key)
            # Do NOT close: leave window re-entrant for accumulated demo runs
            out.append(self._summarize(key[0], key[1], bucket))
        return out

    def _summarize(
        self,
        site_id: str,
        win_start: float,
        bucket: dict[tuple[str, int], AssuranceEvent],
    ) -> KpiWindow:
        events = list(bucket.values())
        completed = len(events)
        healthy = sum(1 for e in events if e.diagnosis == "HEALTHY")
        vehicle_limited = sum(1 for e in events if e.diagnosis == "VEHICLE_LIMITED")
        delivery_loss = sum(1 for e in events if e.diagnosis == "DELIVERY_LOSS")
        supply_limited = sum(1 for e in events if e.diagnosis == "SUPPLY_LIMITED")
        unknown = sum(1 for e in events if e.diagnosis == "UNKNOWN")

        false_dispatches_avoided = sum(
            1
            for e in events
            if e.baseline_would_dispatch
            and not creates_ticket(e.diagnosis, e.confidence)
            and e.diagnosis in ("VEHICLE_LIMITED", "HEALTHY", "SUPPLY_LIMITED")
        )

        latencies_ms: list[float] = []
        for e in events:
            ev_ts = parse_iso_utc(e.event_time, "event_time")
            em_ts = parse_iso_utc(e.emitted_at, "emitted_at")
            latencies_ms.append(max(0.0, (em_ts - ev_ts) * 1000.0))

        avg_latency = sum(latencies_ms) / len(latencies_ms) if latencies_ms else 0.0
        first_attempt = [e for e in events if e.attempt_id == 1]
        first_ok = sum(1 for e in first_attempt if e.diagnosis in ("HEALTHY", "VEHICLE_LIMITED"))
        first_rate = (first_ok / len(first_attempt)) if first_attempt else 0.0

        return KpiWindow(
            site_id=site_id,
            window_start=format_iso_utc(win_start),
            window_end=format_iso_utc(win_start + self.window_s),
            completed=completed,
            healthy=healthy,
            vehicle_limited=vehicle_limited,
            delivery_loss=delivery_loss,
            supply_limited=supply_limited,
            unknown=unknown,
            false_dispatches_avoided=false_dispatches_avoided,
            avg_diagnosis_latency_ms=round(avg_latency, 2),
            first_attempt_success_rate=round(first_rate, 4),
            synthetic=True,
        )
