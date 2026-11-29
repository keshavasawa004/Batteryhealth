"""Tests for duplicate/out-of-order handling and dispatcher idempotency (TRD §7, §12, §13)."""

from __future__ import annotations

import unittest

from core.config import Config
from core.join import CorrelationEngine
from core.schemas import format_iso_utc
from dispatcher.main import DispatcherEngine


class TestDuplicatesAndIdempotency(unittest.TestCase):
    def test_duplicate_and_ooo_dropped_without_changing_outcome(self) -> None:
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
            "seq": 2,
            "soc_pct": 50.0,
            "battery_temp_c": 30.0,
            "requested_kw": 35.0,
        }
        # First accepted
        eng.process_vehicle_raw(v1, now=now)
        # Exact duplicate event_id
        dup = eng.process_vehicle_raw(dict(v1), now=now + 0.5)
        self.assertEqual(dup.duplicates_dropped, 1)
        self.assertEqual(len(dup.correlated), 0)

        # Out-of-order seq=1 after seq=2
        v_ooo = dict(v1)
        v_ooo["event_id"] = "v-ooo"
        v_ooo["seq"] = 1
        ooo = eng.process_vehicle_raw(v_ooo, now=now + 1.0)
        self.assertEqual(ooo.out_of_order_dropped, 1)

    def test_dispatcher_ticket_idempotency_and_vehicle_limited_never_tickets(self) -> None:
        disp = DispatcherEngine()
        now = 1_700_000_000.0

        vl_ev = {
            "event_id": "conn-1|tx-1:1:1",
            "session_id": "conn-1|tx-1",
            "attempt_id": 1,
            "revision": 1,
            "site_id": "site-1",
            "vehicle_id": "veh-1",
            "connector_id": "conn-1",
            "diagnosis": "VEHICLE_LIMITED",
            "confidence": "HIGH",
            "offered_kw": 120.0,
            "requested_kw": 35.0,
            "delivered_kw": 34.0,
            "recommended_action": "NO_TECHNICIAN_DISPATCH",
        }
        disp.process_event(vl_ev, now=now)
        self.assertEqual(len(disp.tickets_created), 0)

        dl_ev = {
            "event_id": "conn-2|tx-2:1:1",
            "session_id": "conn-2|tx-2",
            "attempt_id": 1,
            "revision": 1,
            "site_id": "site-1",
            "vehicle_id": "veh-2",
            "connector_id": "conn-2",
            "diagnosis": "DELIVERY_LOSS",
            "confidence": "MEDIUM",
            "offered_kw": 120.0,
            "requested_kw": 100.0,
            "delivered_kw": 20.0,
            "recommended_action": "DISPATCH_TECHNICIAN",
        }
        disp.process_event(dl_ev, now=now + 1)
        # Replay exact same event_id AND revision 2 upgrade for same attempt -> still 1 ticket
        disp.process_event(dl_ev, now=now + 2)
        dl_ev_rev2 = dict(dl_ev, event_id="conn-2|tx-2:1:2", revision=2, confidence="HIGH")
        disp.process_event(dl_ev_rev2, now=now + 3)
        self.assertEqual(len(disp.tickets_created), 1)


if __name__ == "__main__":
    unittest.main()
