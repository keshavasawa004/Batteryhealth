"""Regression tests for bugs found during brutal audit."""

from __future__ import annotations

import unittest

from core.config import Config
from core.join import CorrelationEngine
from core.kpis import KpiAggregator
from core.schemas import AssuranceEvent, CorrelatedEvent, format_iso_utc
from core.session_state import SessionStateManager


class TestBugRegressions(unittest.TestCase):
    def test_connector_id_with_pipe_does_not_break_correlation(self) -> None:
        now = 1_700_000_000.0
        eng = CorrelationEngine(Config())
        v1 = {
            "schema_version": "1.0",
            "event_id": "v-1",
            "event_type": "VEHICLE_TELEMETRY",
            "event_time": format_iso_utc(now),
            "vehicle_id": "veh-1",
            "site_id": "site-1",
            "id_tag": "tag-1",
            "seq": 1,
            "soc_pct": 50.0,
            "battery_temp_c": 30.0,
            "requested_kw": 35.0,
        }
        e1 = {
            "schema_version": "1.0",
            "event_id": "e-1",
            "event_type": "EVSE_TELEMETRY",
            "event_time": format_iso_utc(now),
            "connector_id": "conn|pipe",
            "site_id": "site-1",
            "id_tag": "tag-1",
            "transaction_id": "tx-1",
            "seq": 1,
            "status": "Charging",
            "offered_kw": 120.0,
            "delivered_kw": 34.0,
        }
        eng.process_vehicle_raw(v1, now=now)
        res1 = eng.process_evse_raw(e1, now=now)
        self.assertEqual(len(res1.correlated), 1)
        # Subsequent vehicle event on bound session must still correlate
        v2 = dict(v1, event_id="v-2", seq=2, event_time=format_iso_utc(now + 1.0))
        res2 = eng.process_vehicle_raw(v2, now=now + 1.0)
        self.assertEqual(len(res2.correlated), 1)
        self.assertEqual(res2.correlated[0].connector_id, "conn|pipe")

    def test_session_state_ttl_eviction_prevents_memory_leak(self) -> None:
        cfg = Config(state_ttl_s=30.0, persistence_s=1.0)
        mgr = SessionStateManager(cfg)
        t0 = 1_700_000_000.0
        iso = format_iso_utc(t0)
        mgr.process_correlated(
            CorrelatedEvent(
                schema_version="1.0",
                session_id="conn-1|tx-1",
                vehicle_id="veh-1",
                connector_id="conn-1",
                transaction_id="tx-1",
                site_id="site-1",
                soc_pct=50.0,
                battery_temp_c=30.0,
                requested_kw=115.0,
                offered_kw=120.0,
                delivered_kw=114.0,
                vehicle_event_id="v-1",
                evse_event_id="e-1",
                vehicle_event_time=iso,
                evse_event_time=iso,
                correlated_at=iso,
            ),
            now=t0,
        )
        self.assertEqual(mgr.active_session_count, 1)
        mgr.tick(t0 + 31.0)
        self.assertEqual(mgr.active_session_count, 0)

    def test_kpi_counts_supply_limited_avoided_dispatch(self) -> None:
        agg = KpiAggregator(window_s=60.0)
        base = 1_700_000_040.0
        ev = AssuranceEvent(
            event_id="s1:1:1",
            session_id="s1",
            attempt_id=1,
            revision=1,
            site_id="site-1",
            vehicle_id="veh-1",
            connector_id="conn-1",
            diagnosis="SUPPLY_LIMITED",
            confidence="HIGH",
            offered_kw=40.0,
            requested_kw=100.0,
            delivered_kw=39.0,
            recommended_action="INVESTIGATE_SUPPLY",
            evidence_status="FRESH",
            baseline_would_dispatch=True,
            event_time=format_iso_utc(base + 5),
            emitted_at=format_iso_utc(base + 6),
        )
        agg.add(ev)
        wins = agg.flush_closed(base + 65.0)
        self.assertEqual(len(wins), 1)
        # Dispatcher creates a ticket for SUPPLY_LIMITED HIGH, so it is not an avoided dispatch.
        self.assertEqual(wins[0].false_dispatches_avoided, 0)


if __name__ == "__main__":
    unittest.main()
