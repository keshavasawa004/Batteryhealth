"""Tests for three-number diagnosis, persistence, revisions, and confidence (TRD §8, §13)."""

from __future__ import annotations

import unittest

from core.config import Config
from core.rules import Action, Diagnosis, evaluate_reading, tol
from core.schemas import CorrelatedEvent, format_iso_utc
from core.session_state import SessionStateManager


def _corr(
    ts: float,
    *,
    offered: float,
    requested: float,
    delivered: float,
    seq: int = 1,
    tx: str = "tx-1",
) -> CorrelatedEvent:
    iso = format_iso_utc(ts)
    return CorrelatedEvent(
        schema_version="1.0",
        session_id=f"conn-1|{tx}",
        vehicle_id="veh-1",
        connector_id="conn-1",
        transaction_id=tx,
        site_id="site-1",
        soc_pct=50.0,
        battery_temp_c=30.0,
        requested_kw=requested,
        offered_kw=offered,
        delivered_kw=delivered,
        vehicle_event_id=f"v-{tx}-{seq}",
        evse_event_id=f"e-{tx}-{seq}",
        vehicle_event_time=iso,
        evse_event_time=iso,
        correlated_at=iso,
    )


class TestDiagnosisRules(unittest.TestCase):
    def test_tolerance_formula(self) -> None:
        self.assertEqual(tol(35.0), 5.0)
        self.assertEqual(tol(120.0), 12.0)

    def test_headline_vehicle_limited_120_35_34(self) -> None:
        out = evaluate_reading(
            offered_kw=120.0, requested_kw=35.0, delivered_kw=34.0,
            vehicle_age_s=0.5, evse_age_s=0.5,
        )
        self.assertEqual(out.diagnosis, Diagnosis.VEHICLE_LIMITED)
        self.assertEqual(out.recommended_action, Action.NO_TECHNICIAN_DISPATCH)

    def test_headline_delivery_loss_120_100_20(self) -> None:
        out = evaluate_reading(
            offered_kw=120.0, requested_kw=100.0, delivered_kw=20.0,
            vehicle_age_s=0.5, evse_age_s=0.5,
        )
        self.assertEqual(out.diagnosis, Diagnosis.DELIVERY_LOSS)
        self.assertEqual(out.recommended_action, Action.DISPATCH_TECHNICIAN)

    def test_supply_limited_60_100_58(self) -> None:
        out = evaluate_reading(
            offered_kw=60.0, requested_kw=100.0, delivered_kw=58.0,
            vehicle_age_s=0.5, evse_age_s=0.5,
        )
        self.assertEqual(out.diagnosis, Diagnosis.SUPPLY_LIMITED)
        self.assertEqual(out.recommended_action, Action.INVESTIGATE_SUPPLY)

    def test_healthy_120_115_114(self) -> None:
        out = evaluate_reading(
            offered_kw=120.0, requested_kw=115.0, delivered_kw=114.0,
            vehicle_age_s=0.5, evse_age_s=0.5,
        )
        self.assertEqual(out.diagnosis, Diagnosis.HEALTHY)
        self.assertEqual(out.recommended_action, Action.NONE)

    def test_conflicting_120_100_118(self) -> None:
        out = evaluate_reading(
            offered_kw=120.0, requested_kw=100.0, delivered_kw=118.0,
            vehicle_age_s=0.5, evse_age_s=0.5,
        )
        self.assertEqual(out.diagnosis, Diagnosis.UNKNOWN)
        self.assertEqual(out.evidence_status, "CONFLICTING")

    def test_persistence_revisions_confidence_and_attempts(self) -> None:
        cfg = Config(persistence_s=5.0, freshness_s=5.0)
        mgr = SessionStateManager(cfg)
        t0 = 1_700_000_000.0

        # Hold VEHICLE_LIMITED from t=0 to t=4 -> no emission yet
        for sec in range(5):
            evs = mgr.process_correlated(_corr(t0 + sec, offered=120.0, requested=35.0, delivered=34.0, seq=sec + 1), now=t0 + sec)
            self.assertEqual(len(evs), 0)

        # At t=5 (held 5s) -> emits revision 1, MEDIUM confidence
        evs = mgr.process_correlated(_corr(t0 + 5, offered=120.0, requested=35.0, delivered=34.0, seq=6), now=t0 + 5)
        self.assertEqual(len(evs), 1)
        parts = evs[0].event_id.split(":")
        self.assertEqual(len(parts), 4)
        self.assertEqual((parts[0], parts[1], parts[3]), ("conn-1|tx-1", "1", "1"))
        self.assertEqual(evs[0].diagnosis, "VEHICLE_LIMITED")
        self.assertEqual(evs[0].confidence, "MEDIUM")

        # At t=10 (held 10s = 2*persistence_s) -> upgrades to HIGH confidence, revision 2
        evs_hi = mgr.process_correlated(_corr(t0 + 10, offered=120.0, requested=35.0, delivered=34.0, seq=11), now=t0 + 10)
        self.assertEqual(len(evs_hi), 1)
        self.assertEqual(evs_hi[0].confidence, "HIGH")
        self.assertEqual(evs_hi[0].revision, 2)

        # New transaction on same (connector, vehicle) increments attempt_id to 2
        evs_new = mgr.process_correlated(_corr(t0 + 20, offered=120.0, requested=100.0, delivered=20.0, seq=1, tx="tx-2"), now=t0 + 20)
        self.assertEqual(len(evs_new), 0)  # needs 5s persistence
        evs_new2 = mgr.process_correlated(_corr(t0 + 25, offered=120.0, requested=100.0, delivered=20.0, seq=2, tx="tx-2"), now=t0 + 25)
        self.assertEqual(len(evs_new2), 1)
        self.assertEqual(evs_new2[0].attempt_id, 2)
        self.assertEqual(evs_new2[0].diagnosis, "DELIVERY_LOSS")


if __name__ == "__main__":
    unittest.main()
