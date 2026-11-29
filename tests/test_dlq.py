"""Tests for schema validation and all DLQ error types (TRD §6, §13)."""

from __future__ import annotations

import unittest

from core.config import Config
from core.join import CorrelationEngine
from core.schemas import DlqErrorType, format_iso_utc


def _valid_vehicle(ts: float = 1_700_000_000.0) -> dict:
    return {
        "schema_version": "1.0",
        "event_id": "v-1",
        "event_type": "VEHICLE_TELEMETRY",
        "event_time": format_iso_utc(ts),
        "vehicle_id": "veh-1",
        "site_id": "site-1",
        "id_tag": "tag-1",
        "seq": 1,
        "soc_pct": 50.0,
        "battery_temp_c": 30.0,
        "requested_kw": 80.0,
    }


def _valid_evse(ts: float = 1_700_000_000.0) -> dict:
    return {
        "schema_version": "1.0",
        "event_id": "e-1",
        "event_type": "EVSE_TELEMETRY",
        "event_time": format_iso_utc(ts),
        "connector_id": "conn-1",
        "site_id": "site-1",
        "id_tag": "tag-1",
        "transaction_id": "tx-1",
        "seq": 1,
        "status": "Charging",
        "offered_kw": 120.0,
        "delivered_kw": 80.0,
    }


class TestDlqErrorTypes(unittest.TestCase):
    def setUp(self) -> None:
        self.now = 1_700_000_000.0
        self.cfg = Config()
        self.engine = CorrelationEngine(self.cfg)

    def _assert_dlq_fields(self, dlq, expected_type: DlqErrorType, expected_topic: str) -> None:
        d = dlq.to_dict()
        self.assertEqual(d["error_type"], expected_type.value)
        self.assertEqual(d["source_topic"], expected_topic)
        self.assertTrue(d["error_message"])
        self.assertTrue(d["processed_at"])
        self.assertIn("original_payload", d)

    def test_invalid_json(self) -> None:
        res = self.engine.process_vehicle_raw(b"{not-json", now=self.now)
        self.assertEqual(len(res.dlq), 1)
        self._assert_dlq_fields(res.dlq[0], DlqErrorType.INVALID_JSON, self.cfg.topic_vehicle_raw)

    def test_missing_field(self) -> None:
        v = _valid_vehicle(self.now)
        del v["vehicle_id"]
        res = self.engine.process_vehicle_raw(v, now=self.now)
        self.assertEqual(len(res.dlq), 1)
        self._assert_dlq_fields(res.dlq[0], DlqErrorType.MISSING_FIELD, self.cfg.topic_vehicle_raw)

    def test_invalid_power_negative(self) -> None:
        v = _valid_vehicle(self.now)
        v["requested_kw"] = -5.0
        res = self.engine.process_vehicle_raw(v, now=self.now)
        self.assertEqual(len(res.dlq), 1)
        self._assert_dlq_fields(res.dlq[0], DlqErrorType.INVALID_POWER, self.cfg.topic_vehicle_raw)

    def test_invalid_power_nan(self) -> None:
        e = _valid_evse(self.now)
        e["delivered_kw"] = float("nan")
        res = self.engine.process_evse_raw(e, now=self.now)
        self.assertEqual(len(res.dlq), 1)
        self._assert_dlq_fields(res.dlq[0], DlqErrorType.INVALID_POWER, self.cfg.topic_evse_raw)

    def test_invalid_timestamp(self) -> None:
        v = _valid_vehicle(self.now)
        v["event_time"] = "not-a-timestamp"
        res = self.engine.process_vehicle_raw(v, now=self.now)
        self.assertEqual(len(res.dlq), 1)
        self._assert_dlq_fields(res.dlq[0], DlqErrorType.INVALID_TIMESTAMP, self.cfg.topic_vehicle_raw)

    def test_unknown_schema_version(self) -> None:
        v = _valid_vehicle(self.now)
        v["schema_version"] = "9.9"
        res = self.engine.process_vehicle_raw(v, now=self.now)
        self.assertEqual(len(res.dlq), 1)
        self._assert_dlq_fields(res.dlq[0], DlqErrorType.UNKNOWN_SCHEMA_VERSION, self.cfg.topic_vehicle_raw)

    def test_late_event(self) -> None:
        # Advance stream watermark to self.now, then send an event 45s behind watermark (> 30s tolerance)
        v_head = _valid_vehicle(self.now)
        v_head["event_id"] = "v-head"
        v_head["seq"] = 2
        self.engine.process_vehicle_raw(v_head, now=self.now)

        v = _valid_vehicle(self.now - 45.0)
        res = self.engine.process_vehicle_raw(v, now=self.now)
        self.assertEqual(len(res.dlq), 1)
        self._assert_dlq_fields(res.dlq[0], DlqErrorType.LATE_EVENT, self.cfg.topic_vehicle_raw)

    def test_unresolved_correlation(self) -> None:
        e = _valid_evse(self.now)
        res = self.engine.process_evse_raw(e, now=self.now)
        self.assertEqual(len(res.correlated), 0)
        self.assertEqual(len(res.dlq), 0)
        tick_res = self.engine.tick(self.now + 11.0)
        self.assertEqual(len(tick_res.dlq), 1)
        self._assert_dlq_fields(tick_res.dlq[0], DlqErrorType.UNRESOLVED_CORRELATION, self.cfg.topic_evse_raw)

    def test_ambiguous_correlation(self) -> None:
        v1 = _valid_vehicle(self.now)
        v1["event_id"] = "v-1"
        v1["vehicle_id"] = "veh-1"
        v2 = _valid_vehicle(self.now)
        v2["event_id"] = "v-2"
        v2["vehicle_id"] = "veh-2"
        self.engine.process_vehicle_raw(v1, now=self.now)
        self.engine.process_vehicle_raw(v2, now=self.now)
        res = self.engine.process_evse_raw(_valid_evse(self.now), now=self.now)
        self.assertEqual(len(res.correlated), 0)
        self.assertEqual(len(res.dlq), 1)
        self._assert_dlq_fields(res.dlq[0], DlqErrorType.AMBIGUOUS_CORRELATION, self.cfg.topic_evse_raw)


if __name__ == "__main__":
    unittest.main()
