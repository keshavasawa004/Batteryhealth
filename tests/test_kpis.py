"""Tests for 60s tumbling-window KPI aggregation (TRD §10, §13)."""

from __future__ import annotations

import unittest

from core.kpis import KpiAggregator
from core.schemas import AssuranceEvent, format_iso_utc


def _assure(
    sid: str,
    *,
    site: str = "site-1",
    attempt: int = 1,
    rev: int = 1,
    diag: str = "VEHICLE_LIMITED",
    action: str = "NO_TECHNICIAN_DISPATCH",
    baseline_dispatch: bool = True,
    ev_ts: float = 1_700_000_040.0,
) -> AssuranceEvent:
    return AssuranceEvent(
        event_id=f"{sid}:{attempt}:{rev}",
        session_id=sid,
        attempt_id=attempt,
        revision=rev,
        site_id=site,
        vehicle_id="veh-1",
        connector_id="conn-1",
        diagnosis=diag,
        confidence="HIGH",
        offered_kw=120.0,
        requested_kw=35.0,
        delivered_kw=34.0,
        recommended_action=action,
        evidence_status="FRESH",
        baseline_would_dispatch=baseline_dispatch,
        event_time=format_iso_utc(ev_ts),
        emitted_at=format_iso_utc(ev_ts + 0.1),
    )


class TestKpis(unittest.TestCase):
    def test_unique_terminal_counting_and_window_boundary(self) -> None:
        agg = KpiAggregator(window_s=60.0)
        # Window [1700000040, 1700000100)
        base = 1_700_000_040.0
        # Two revisions for same (session, attempt) -> counted once, latest revision wins
        agg.add(_assure("s1", rev=1, diag="UNKNOWN", action="NONE", baseline_dispatch=True, ev_ts=base + 5))
        agg.add(_assure("s1", rev=2, diag="VEHICLE_LIMITED", action="NO_TECHNICIAN_DISPATCH", baseline_dispatch=True, ev_ts=base + 10))
        # Second session in same window
        agg.add(_assure("s2", rev=1, diag="DELIVERY_LOSS", action="DISPATCH_TECHNICIAN", baseline_dispatch=True, ev_ts=base + 15))
        # Different site in same time window
        agg.add(_assure("s3", site="site-2", rev=1, diag="HEALTHY", action="NONE", baseline_dispatch=False, ev_ts=base + 20))

        # Not closed yet before window_end
        self.assertEqual(len(agg.flush_closed(base + 50.0)), 0)

        # Closed after window_end
        closed = agg.flush_closed(base + 65.0)
        self.assertEqual(len(closed), 2)
        s1_kpi = next(k for k in closed if k.site_id == "site-1")
        self.assertEqual(s1_kpi.completed, 2)
        self.assertEqual(s1_kpi.vehicle_limited, 1)
        self.assertEqual(s1_kpi.delivery_loss, 1)
        self.assertEqual(s1_kpi.unknown, 0)
        self.assertEqual(s1_kpi.false_dispatches_avoided, 1)
        self.assertTrue(s1_kpi.synthetic)


if __name__ == "__main__":
    unittest.main()
