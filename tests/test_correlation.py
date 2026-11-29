"""Tests for two-stream correlation engine (TRD §7, §13)."""

from __future__ import annotations

import unittest

from core.config import Config
from core.join import CorrelationEngine
from core.schemas import DlqErrorType, format_iso_utc


def _veh(vid: str, site: str, tag: str, ts: float, seq: int = 1, eid: str | None = None) -> dict:
    return {
        "schema_version": "1.0",
        "event_id": eid or f"v-{vid}-{seq}",
        "event_type": "VEHICLE_TELEMETRY",
        "event_time": format_iso_utc(ts),
        "vehicle_id": vid,
        "site_id": site,
        "id_tag": tag,
        "seq": seq,
        "soc_pct": 50.0,
        "battery_temp_c": 30.0,
        "requested_kw": 35.0,
    }


def _evse(cid: str, site: str, tag: str, tx: str, ts: float, seq: int = 1, eid: str | None = None) -> dict:
    return {
        "schema_version": "1.0",
        "event_id": eid or f"e-{cid}-{seq}",
        "event_type": "EVSE_TELEMETRY",
        "event_time": format_iso_utc(ts),
        "connector_id": cid,
        "site_id": site,
        "id_tag": tag,
        "transaction_id": tx,
        "seq": seq,
        "status": "Charging",
        "offered_kw": 120.0,
        "delivered_kw": 34.0,
    }


class TestCorrelation(unittest.TestCase):
    def test_unique_match_and_deterministic_session_id(self) -> None:
        now = 1_700_000_000.0
        eng = CorrelationEngine(Config())
        eng.process_vehicle_raw(_veh("veh-1", "site-A", "tag-1", now), now=now)
        res = eng.process_evse_raw(_evse("conn-1", "site-A", "tag-1", "tx-99", now + 2.0), now=now + 2.0)
        self.assertEqual(len(res.correlated), 1)
        corr = res.correlated[0]
        self.assertEqual(corr.session_id, "conn-1|tx-99")
        self.assertEqual(corr.vehicle_id, "veh-1")
        self.assertEqual(corr.vehicle_event_id, "v-veh-1-1")
        self.assertEqual(corr.evse_event_id, "e-conn-1-1")

    def test_evse_arrives_before_vehicle_resolves_within_window(self) -> None:
        now = 1_700_000_000.0
        eng = CorrelationEngine(Config())
        res1 = eng.process_evse_raw(_evse("conn-1", "site-A", "tag-1", "tx-1", now), now=now)
        self.assertEqual(len(res1.correlated), 0)
        res2 = eng.process_vehicle_raw(_veh("veh-1", "site-A", "tag-1", now + 3.0), now=now + 3.0)
        self.assertEqual(len(res2.correlated), 1)
        self.assertEqual(res2.correlated[0].session_id, "conn-1|tx-1")

    def test_window_boundary(self) -> None:
        now = 1_700_000_000.0
        eng = CorrelationEngine(Config(correlation_window_s=10.0))
        eng.process_vehicle_raw(_veh("veh-1", "site-A", "tag-1", now), now=now)
        # 10.0s diff is inside window
        res_ok = eng.process_evse_raw(_evse("conn-1", "site-A", "tag-1", "tx-1", now + 10.0), now=now + 10.0)
        self.assertEqual(len(res_ok.correlated), 1)

        # 10.1s diff is outside window
        eng2 = CorrelationEngine(Config(correlation_window_s=10.0))
        eng2.process_vehicle_raw(_veh("veh-1", "site-A", "tag-1", now), now=now)
        res_out = eng2.process_evse_raw(_evse("conn-1", "site-A", "tag-1", "tx-1", now + 10.1), now=now + 10.1)
        self.assertEqual(len(res_out.correlated), 0)
        tick_res = eng2.tick(now + 21.0)
        self.assertEqual(tick_res.dlq[0].error_type, DlqErrorType.UNRESOLVED_CORRELATION.value)

    def test_cross_site_isolation(self) -> None:
        now = 1_700_000_000.0
        eng = CorrelationEngine(Config())
        eng.process_vehicle_raw(_veh("veh-1", "site-A", "tag-shared", now), now=now)
        res = eng.process_evse_raw(_evse("conn-1", "site-B", "tag-shared", "tx-1", now), now=now)
        self.assertEqual(len(res.correlated), 0)

    def test_bounded_state_and_ttl_eviction(self) -> None:
        now = 1_700_000_000.0
        eng = CorrelationEngine(Config(max_candidates_per_tag=2, state_ttl_s=60.0))
        for i in range(5):
            eng.process_vehicle_raw(_veh(f"veh-{i}", "site-A", "tag-1", now + i), now=now + i)
        # Bucket capped at 2
        self.assertEqual(len(eng._latest_vehicle[("site-A", "tag-1")]), 2)
        eng.tick(now + 100.0)
        self.assertEqual(eng.state_counts["vehicle_buckets"], 0)


if __name__ == "__main__":
    unittest.main()
