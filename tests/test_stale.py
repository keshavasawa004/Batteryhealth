"""Tests for silent-stream stale detection via tick(now) (TRD §8, §13)."""

from __future__ import annotations

import unittest

from core.config import Config
from core.schemas import CorrelatedEvent, format_iso_utc
from core.session_state import SessionStateManager


class TestStaleDetection(unittest.TestCase):
    def test_silent_stream_triggers_unknown_via_tick(self) -> None:
        cfg = Config(freshness_s=5.0, persistence_s=2.0)
        mgr = SessionStateManager(cfg)
        t0 = 1_700_000_000.0

        # Feed healthy readings for t=0..3s so diagnosis is HEALTHY
        for s in range(4):
            iso = format_iso_utc(t0 + s)
            ev = CorrelatedEvent(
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
                vehicle_event_id=f"v-{s}",
                evse_event_id=f"e-{s}",
                vehicle_event_time=iso,
                evse_event_time=iso,
                correlated_at=iso,
            )
            mgr.process_correlated(ev, now=t0 + s)

        # Now both streams go completely silent; tick at t0+3+5.1s
        stale_evs = mgr.tick(t0 + 8.1)
        self.assertEqual(len(stale_evs), 1)
        self.assertEqual(stale_evs[0].diagnosis, "UNKNOWN")
        self.assertEqual(stale_evs[0].evidence_status, "STALE_BOTH")
        self.assertEqual(stale_evs[0].confidence, "LOW")

    def test_silent_vehicle_while_evse_continues(self) -> None:
        cfg = Config(freshness_s=5.0, persistence_s=2.0)
        mgr = SessionStateManager(cfg)
        t0 = 1_700_000_000.0

        for s in range(3):
            iso = format_iso_utc(t0 + s)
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
                    vehicle_event_id=f"v-{s}",
                    evse_event_id=f"e-{s}",
                    vehicle_event_time=iso,
                    evse_event_time=iso,
                    correlated_at=iso,
                ),
                now=t0 + s,
            )

        # At t0 + 8.0, EVSE sends a new event_id, but vehicle_event_id is still v-2 (last seen at t0+2)
        iso8 = format_iso_utc(t0 + 8)
        evs = mgr.process_correlated(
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
                vehicle_event_id="v-2",
                evse_event_id="e-8",
                vehicle_event_time=format_iso_utc(t0 + 2),
                evse_event_time=iso8,
                correlated_at=iso8,
            ),
            now=t0 + 8,
        )
        self.assertEqual(len(evs), 1)
        self.assertEqual(evs[0].diagnosis, "UNKNOWN")
        self.assertEqual(evs[0].evidence_status, "STALE_VEHICLE")


if __name__ == "__main__":
    unittest.main()
