"""Stage 0 / 0.5: Failing regression tests for audit findings F1–F12 + small defects.

RULES:
- Every test in this file must FAIL against the unmodified codebase.
- The failure reason must match the docstring (not a vacuous empty-set comparison).
- No test imports fastapi (not installed in this environment); backend route
  coverage uses AST inspection instead.
- Tests are pure unittest; no external network calls.

Run:  python -m unittest tests.test_audit_regressions -v
Expected:  all FAIL (or ERROR for missing DlqErrorType members)
"""

from __future__ import annotations

import ast
import inspect
import time
import unittest
from pathlib import Path

from adapters.memory_io import InMemoryBus
from core.config import Config
from core.dedupe import SeqTracker
from core.join import CorrelationEngine
from core.kpis import KpiAggregator
from core.rules import Diagnosis, evaluate_reading, tol
from core.schemas import (
    AssuranceEvent,
    CorrelatedEvent,
    DlqErrorType,
    EventValidationError,
    format_iso_utc,
    parse_vehicle_event,
    parse_evse_event,
)
from core.session_state import SessionStateManager
from correlate.main import step_memory as correlate_step
from diagnose.main import step_memory as diagnose_step
from dispatcher.main import DispatcherEngine

_ROOT = Path(__file__).resolve().parent.parent


# ---------------------------------------------------------------------------
# Shared helpers
# ---------------------------------------------------------------------------

def _make_vehicle(*, event_id: str, t: float, vehicle_id: str = "veh-0001",
                  site_id: str = "site-01", id_tag: str = "tag-01",
                  seq: int, requested_kw: float = 35.0,
                  schema_version: object = "1.0") -> dict:
    return {
        "schema_version": schema_version,
        "event_id": event_id,
        "event_type": "VEHICLE_TELEMETRY",
        "event_time": format_iso_utc(t),
        "vehicle_id": vehicle_id,
        "site_id": site_id,
        "id_tag": id_tag,
        "seq": seq,
        "soc_pct": 50.0,
        "battery_temp_c": 30.0,
        "requested_kw": requested_kw,
    }


def _make_evse(*, event_id: str, t: float, connector_id: str = "conn-0001",
               site_id: str = "site-01", id_tag: str = "tag-01",
               transaction_id: str = "tx-001", seq: int,
               status: str = "Charging", offered_kw: float = 120.0,
               delivered_kw: float = 20.0,
               schema_version: object = "1.0") -> dict:
    return {
        "schema_version": schema_version,
        "event_id": event_id,
        "event_type": "EVSE_TELEMETRY",
        "event_time": format_iso_utc(t),
        "connector_id": connector_id,
        "site_id": site_id,
        "id_tag": id_tag,
        "transaction_id": transaction_id,
        "seq": seq,
        "status": status,
        "offered_kw": offered_kw,
        "delivered_kw": delivered_kw,
    }


def _make_corr(session_id: str = "conn-0001|tx-001", t: float = 1_700_000_000.0,
               vehicle_id: str = "veh-0001", offered_kw: float = 120.0,
               requested_kw: float = 35.0, delivered_kw: float = 34.0) -> CorrelatedEvent:
    iso = format_iso_utc(t)
    parts = session_id.split("|", 1)
    return CorrelatedEvent(
        schema_version="1.0",
        session_id=session_id,
        vehicle_id=vehicle_id,
        connector_id=parts[0],
        transaction_id=parts[1],
        site_id="site-01",
        soc_pct=50.0,
        battery_temp_c=30.0,
        requested_kw=requested_kw,
        offered_kw=offered_kw,
        delivered_kw=delivered_kw,
        vehicle_event_id="v-1",
        evse_event_id="e-1",
        vehicle_event_time=iso,
        evse_event_time=iso,
        correlated_at=iso,
    )


def _delivery_loss_event(event_id: str = "ev-001") -> dict:
    return {
        "event_id": event_id,
        "session_id": "conn-1|tx-1",
        "attempt_id": 1,
        "site_id": "site-1",
        "connector_id": "conn-1",
        "vehicle_id": "veh-1",
        "diagnosis": "DELIVERY_LOSS",
        "confidence": "HIGH",
        "recommended_action": "DISPATCH_TECHNICIAN",
        "offered_kw": 120.0,
        "requested_kw": 100.0,
        "delivered_kw": 20.0,
    }


# ===========================================================================
# F1a — seq restart on new transaction silently dropped by SeqTracker
# ===========================================================================

class TestF1SeqRestartSilentlyDropped(unittest.TestCase):
    """
    SeqTracker has no TTL and treats any seq <= max_seen as out-of-order.
    When a new transaction on the same entity restarts seq at 1, all events
    are dropped as OOO → correlated = 0 for the second run.
    """

    def test_seq_reset_on_new_transaction_is_silently_dropped(self) -> None:
        cfg = Config(
            correlation_window_s=10.0,
            late_tolerance_s=300.0,
            persistence_s=1.0,
            freshness_s=5.0,
        )
        eng = CorrelationEngine(cfg)
        t0 = 1_700_000_000.0

        # Run 1: veh-0001/conn-0001, tx demo-1-0001, seq 1..3
        for seq in range(1, 4):
            t = t0 + seq
            eng.process_vehicle_raw(
                _make_vehicle(event_id=f"v-veh-0001-demo-1-0001-{seq}", t=t, seq=seq, requested_kw=35.0),
                now=t,
            )
            eng.process_evse_raw(
                _make_evse(event_id=f"e-conn-0001-demo-1-0001-{seq}", t=t, transaction_id="demo-1-0001",
                           seq=seq, offered_kw=120.0, delivered_kw=34.0),
                now=t,
            )

        # Run 2: same vehicle/connector, NEW tx, seq RESTARTS at 1, time advances +100 s
        t_run2 = t0 + 100.0
        correlated_run2 = 0
        for seq in range(1, 4):
            t = t_run2 + seq
            res_v = eng.process_vehicle_raw(
                _make_vehicle(event_id=f"v-veh-0001-demo-2-0001-{seq}", t=t, seq=seq, requested_kw=100.0),
                now=t,
            )
            res_e = eng.process_evse_raw(
                _make_evse(event_id=f"e-conn-0001-demo-2-0001-{seq}", t=t, transaction_id="demo-2-0001",
                           seq=seq, offered_kw=120.0, delivered_kw=20.0),
                now=t,
            )
            correlated_run2 += len(res_v.correlated) + len(res_e.correlated)

        self.assertGreater(
            correlated_run2, 0,
            f"correlated = {correlated_run2} for run 2 after seq reset. "
            "SeqTracker has no TTL; seq=1 on a new transaction triggers seq_regression "
            "and OOO-drops all run-2 events silently.",
        )


# ===========================================================================
# F1b — Generator reruns produce identical event_ids (dedupe kills run 2)
# ===========================================================================

class TestF1IdenticalEventIds(unittest.TestCase):
    def test_identical_event_ids_across_generator_reruns(self) -> None:
        from generator.scenarios import ScenarioName, build_sessions, generate_timeline

        t0 = 1_700_000_000.0

        def _collect_ids(tx_prefix: str) -> set[str]:
            sessions = build_sessions(num_sessions=2, scenario=ScenarioName.DELIVERY_LOSS,
                                      seed=42, tx_prefix=tx_prefix)
            timeline = generate_timeline(sessions=sessions, start_ts=t0, duration_s=5.0, seed=42)
            ids: set[str] = set()
            for tick in timeline:
                for _, payload in tick.vehicle_events:
                    ids.add(payload["event_id"])
                for _, payload in tick.evse_events:
                    ids.add(payload["event_id"])
            return ids

        ids_run1 = _collect_ids("tx")
        ids_run2 = _collect_ids("tx")  # same prefix → same ids (bug)

        shared = ids_run1 & ids_run2
        self.assertEqual(
            len(shared), 0,
            f"Generator produced {len(shared)} shared event_ids between two runs with "
            "the same tx_prefix. Run-2 events are silently deduped. "
            "Fix: embed a unique run_id in every event_id.",
        )


# ===========================================================================
# F2a — pending_evse TTL never fires while stream is active
# ===========================================================================

class TestF2PendingEvseTtlRefreshed(unittest.TestCase):
    """
    _pending_evse[session_id] = (event, now) overwrites received_at on every
    EVSE arrival. While the stream is live, tick() always sees
    now - received_at < correlation_window_s → never fires.
    """

    def test_pending_evse_first_seen_not_refreshed(self) -> None:
        """
        The root cause: received_at is refreshed on each event.
        2 EVSE events 2 s apart; tick at t0+4; window=3 s.
        Current: 4-2=2 < 3 → no expire.
        Fixed: 4-0=4 >= 3 → expires → 1 DLQ.
        """
        cfg = Config(correlation_window_s=3.0, late_tolerance_s=300.0)
        eng = CorrelationEngine(cfg)
        t0 = 1_700_000_000.0

        eng.process_evse_raw(_make_evse(event_id="e-1", t=t0, seq=1,
                                        offered_kw=50.0, delivered_kw=20.0), now=t0)
        eng.process_evse_raw(_make_evse(event_id="e-2", t=t0 + 2.0, seq=2,
                                        offered_kw=50.0, delivered_kw=20.0), now=t0 + 2.0)

        result = eng.tick(t0 + 4.0)
        dlq_unresolved = [r for r in result.dlq
                          if r.error_type == DlqErrorType.UNRESOLVED_CORRELATION.value]
        self.assertEqual(
            len(dlq_unresolved), 1,
            f"Expected 1 UNRESOLVED_CORRELATION DLQ (first_seen_at=t0 → expired at t0+4), "
            f"got {len(dlq_unresolved)}. Bug: received_at is refreshed to t0+2, "
            "so t0+4-t0+2=2 < 3 → no expire.",
        )

    def test_unresolved_dlq_fires_during_active_evse_stream(self) -> None:
        """
        When EVSE events arrive continuously (1/s) with no vehicle,
        the UNRESOLVED_CORRELATION DLQ must fire after correlation_window_s
        of continuous arrival (measured from first_seen_at, not last received_at).
        Currently 0 DLQ records fire while the stream is running.
        """
        cfg = Config(correlation_window_s=5.0, late_tolerance_s=300.0)
        eng = CorrelationEngine(cfg)
        t0 = 1_700_000_000.0

        dlq_during_stream: list = []
        # 9 ticks: at t0+7 (7s from t0+1=first_seen) the window must have expired
        for seq in range(1, 10):
            t = t0 + seq
            eng.process_evse_raw(
                _make_evse(event_id=f"e-{seq}", t=t, seq=seq,
                           offered_kw=120.0, delivered_kw=20.0),
                now=t,
            )
            result = eng.tick(t)
            dlq_during_stream.extend(
                r for r in result.dlq
                if r.error_type == DlqErrorType.UNRESOLVED_CORRELATION.value
            )

        self.assertGreater(
            len(dlq_during_stream), 0,
            "No UNRESOLVED_CORRELATION DLQ fired during 9 s of continuous EVSE events. "
            "Bug: received_at is refreshed on each event; now - received_at is always < "
            "correlation_window_s while stream is active. "
            "Fix: track first_seen_at and do not update it.",
        )


# ===========================================================================
# F2b — EVSE-only session must surface NO_VEHICLE_TELEMETRY assurance event
# ===========================================================================

class TestF2NoVehicleAssuranceEvent(unittest.TestCase):
    """
    After correlation_window_s elapses with no vehicle, the pipeline must
    produce an assurance event with evidence_status='NO_VEHICLE_TELEMETRY'.
    Currently: correlate emits only a DLQ record; nothing reaches diagnose;
    assurance topic stays empty.
    """

    def test_evse_only_session_surfaces_no_vehicle_assurance_event(self) -> None:
        cfg = Config(
            correlation_window_s=5.0,
            late_tolerance_s=300.0,
            persistence_s=1.0,
            freshness_s=3.0,
        )
        bus = InMemoryBus()
        eng = CorrelationEngine(cfg)
        mgr = SessionStateManager(cfg)
        t0 = 1_700_000_000.0

        # 7 EVSE events, 1/s; no vehicle events
        for seq in range(1, 8):
            t = t0 + seq
            bus.publish(cfg.topic_evse_raw, "conn-0001",
                        _make_evse(event_id=f"e-{seq}", t=t, seq=seq,
                                   offered_kw=120.0, delivered_kw=20.0),
                        timestamp=t)
            correlate_step(bus, eng, cfg, t)
            diagnose_step(bus, mgr, cfg, t)

        # Tick well past window (first_seen ~ t0+1, window=5 → expired at t0+6)
        correlate_step(bus, eng, cfg, t0 + 20.0)
        diagnose_step(bus, mgr, cfg, t0 + 20.0)

        # Collect all assurance events emitted
        assurance_msgs = bus.drain(cfg.topic_assurance)
        no_veh_events = [
            m for m in assurance_msgs
            if m.value.get("evidence_status") == "NO_VEHICLE_TELEMETRY"
        ]
        self.assertGreater(
            len(no_veh_events), 0,
            f"Expected ≥1 assurance event with evidence_status=NO_VEHICLE_TELEMETRY, "
            f"got 0 (total assurance={len(assurance_msgs)}). "
            "Current code: correlate emits UNRESOLVED_CORRELATION DLQ only; no marker "
            "reaches diagnose; assurance topic stays empty for vehicle-less sessions.",
        )


# ===========================================================================
# F3 — Healthy session ends as UNKNOWN/STALE_BOTH (EVSE status ignored)
# ===========================================================================

class TestF3HealthySessionEndsUnknown(unittest.TestCase):
    """
    12 s of healthy telemetry followed by a terminal EVSE status (Available).
    After fix: session is CLOSED; last emitted HEALTHY stands; no UNKNOWN.
    Current: EVSE status is never read; 30 s silence → STALE_BOTH → UNKNOWN.
    """

    def test_healthy_then_terminal_evse_no_unknown(self) -> None:
        cfg = Config(
            correlation_window_s=10.0,
            late_tolerance_s=300.0,
            persistence_s=2.0,
            freshness_s=5.0,
        )
        eng = CorrelationEngine(cfg)
        mgr = SessionStateManager(cfg)
        t0 = 1_700_000_000.0

        # 12 ticks of healthy telemetry, process correlations into diagnose
        for seq in range(1, 13):
            t = t0 + seq
            eng.process_vehicle_raw(
                _make_vehicle(event_id=f"v-{seq}", t=t, seq=seq, requested_kw=115.0),
                now=t,
            )
            res = eng.process_evse_raw(
                _make_evse(event_id=f"e-{seq}", t=t, seq=seq, status="Charging",
                           offered_kw=120.0, delivered_kw=114.0),
                now=t,
            )
            for corr in res.correlated:
                mgr.process_correlated(corr, now=t)

        # Terminal EVSE event: status=Available
        t_end = t0 + 13.0
        res = eng.process_evse_raw(
            _make_evse(event_id="e-terminal", t=t_end, seq=13,
                       status="Available", offered_kw=0.0, delivered_kw=0.0),
            now=t_end,
        )
        for corr in res.correlated:
            mgr.process_correlated(corr, now=t_end)

        # 30 s of silence; tick must NOT emit UNKNOWN for a closed session
        unknown_emitted: list[AssuranceEvent] = []
        for dt in range(1, 31):
            evts = mgr.tick(t_end + dt)
            unknown_emitted.extend(e for e in evts if e.diagnosis == "UNKNOWN")

        self.assertEqual(
            len(unknown_emitted), 0,
            f"Expected 0 UNKNOWN events after terminal EVSE status=Available, "
            f"got {len(unknown_emitted)}. "
            "Current code: EVSE status field is never read; silence causes STALE_BOTH → UNKNOWN.",
        )


# ===========================================================================
# F4a — Ticket lost permanently on first webhook failure
# ===========================================================================

class TestF4TicketLostOnWebhookFailure(unittest.TestCase):
    """
    Current code marks attempt_key ticketed and appends to tickets_created
    BEFORE calling the sender. A send failure leaves a "phantom" ticket that
    is never retried and never received by the webhook.
    """

    def test_ticket_lost_on_sender_failure_attempt_key_locked(self) -> None:
        def _always_fail(payload):
            raise ConnectionError("simulated webhook failure")

        engine = DispatcherEngine(ticket_sender=_always_fail)
        try:
            engine.process_event(_delivery_loss_event(), now=1_700_000_000.0)
        except Exception:
            pass

        # tickets_created must be 0 — no ticket was delivered
        self.assertEqual(
            len(engine.tickets_created), 0,
            "tickets_created must be 0 when sender failed — ticket was not delivered. "
            "Current: appended to tickets_created before send.",
        )
        # attempt_key must NOT be locked (redelivery must be able to retry)
        attempt_key = ("conn-1|tx-1", 1, "DELIVERY_LOSS")
        self.assertNotIn(
            attempt_key, engine._ticketed_attempts,
            "attempt_key is recorded after a failed send, permanently suppressing retries. "
            "Must not be recorded until send succeeds.",
        )


# ===========================================================================
# F4b — Retry-then-success must yield exactly one ticket
# ===========================================================================

class TestF4RetryThenSuccess(unittest.TestCase):
    def test_retry_then_success_gives_exactly_one_ticket(self) -> None:
        """
        Sender fails twice, succeeds on attempt 3. Must result in exactly 1
        ticket received. Current code has no retry → ConnectionError propagates,
        0 tickets received, attempt_key locked.
        """
        call_count = {"n": 0}
        received: list[dict] = []

        def _flaky_sender(payload: dict) -> None:
            call_count["n"] += 1
            if call_count["n"] < 3:
                raise ConnectionError("transient failure")
            received.append(payload)

        engine = DispatcherEngine(ticket_sender=_flaky_sender)
        try:
            engine.process_event(_delivery_loss_event(), now=1_700_000_000.0)
        except Exception:
            pass  # current code raises; after fix it must not

        self.assertEqual(
            len(received), 1,
            f"Expected exactly 1 ticket after 2 transient failures + 1 success, "
            f"got {len(received)} (sender called {call_count['n']} times). "
            "Current code: no retry; first failure propagates; 0 tickets delivered.",
        )
        self.assertEqual(len(engine.tickets_created), 1,
                         "tickets_created must be 1 after retry succeeds.")


# ===========================================================================
# F4c — Always-failing sender must produce TICKET_DELIVERY_FAILED DLQ type
# ===========================================================================

class TestF4AlwaysFailDlqType(unittest.TestCase):
    def test_ticket_delivery_failed_dlq_error_type_exists(self) -> None:
        """
        DlqErrorType.TICKET_DELIVERY_FAILED must exist for F4 fix.
        Currently missing → AttributeError / member-not-found.
        """
        all_values = [e.value for e in DlqErrorType]
        self.assertIn(
            "TICKET_DELIVERY_FAILED", all_values,
            f"DlqErrorType.TICKET_DELIVERY_FAILED does not exist. "
            f"Current members: {all_values}. "
            "Required: when all retries exhausted, write a dead-letter record.",
        )

    def test_always_failing_sender_produces_dlq_record_not_locked_attempt(self) -> None:
        """
        When all retries are exhausted: 0 tickets_created, attempt_key NOT locked,
        and DispatcherEngine must signal the DLQ externally (via a callback or
        return value). Current: raises immediately, attempt_key locked, no DLQ.
        """
        def _always_fail(payload: dict) -> None:
            raise ConnectionError("always fails")

        engine = DispatcherEngine(ticket_sender=_always_fail)
        # process_event must NOT raise after fix (it handles internally)
        try:
            result = engine.process_event(_delivery_loss_event(), now=1_700_000_000.0)
        except Exception as exc:
            self.fail(
                f"process_event raised {type(exc).__name__} on sender failure. "
                "After fix it must catch all retries internally and dead-letter."
            )

        self.assertEqual(len(engine.tickets_created), 0,
                         "tickets_created must be 0 when all retries fail.")
        attempt_key = ("conn-1|tx-1", 1, "DELIVERY_LOSS")
        self.assertNotIn(
            attempt_key, engine._ticketed_attempts,
            "attempt_key must NOT be locked when delivery failed; "
            "a redelivered message must retry.",
        )


# ===========================================================================
# F5 — Integer schema_version rejected
# ===========================================================================

class TestF5IntegerSchemaVersionRejected(unittest.TestCase):
    def test_integer_schema_version_1_accepted(self) -> None:
        payload = {
            "schema_version": 1,  # integer — must be accepted & normalised
            "event_id": "EV-001-1",
            "event_type": "VEHICLE_TELEMETRY",
            "event_time": "2024-01-15T10:30:00Z",
            "vehicle_id": "EV-001",
            "site_id": "SITE-01",
            "id_tag": "TAG-001",
            "seq": 1,
            "soc_pct": 65.5,
            "battery_temp_c": 28.3,
            "requested_kw": 50.0,
        }
        try:
            result = parse_vehicle_event(payload)
            self.assertEqual(result.schema_version, "1.0",
                             "schema_version=1 (int) must be normalised to '1.0'.")
        except EventValidationError as exc:
            self.fail(
                f"parse_vehicle_event raised {exc.error_type}: {exc.message} "
                "for schema_version=1 (int). Must accept 1, '1', '1.0'."
            )

    def test_string_1_schema_version_accepted(self) -> None:
        payload = {
            "schema_version": "1",  # string "1" — must also be accepted
            "event_id": "EV-001-2",
            "event_type": "VEHICLE_TELEMETRY",
            "event_time": "2024-01-15T10:30:00Z",
            "vehicle_id": "EV-001",
            "site_id": "SITE-01",
            "id_tag": "TAG-001",
            "seq": 1,
            "soc_pct": 65.5,
            "battery_temp_c": 28.3,
            "requested_kw": 50.0,
        }
        try:
            result = parse_vehicle_event(payload)
            self.assertEqual(result.schema_version, "1.0")
        except EventValidationError as exc:
            self.fail(
                f"parse_vehicle_event raised {exc.error_type}: {exc.message} "
                "for schema_version='1'. Must normalise to '1.0'."
            )

    def test_unknown_version_still_rejected(self) -> None:
        """Guard test — unknown versions must still be rejected. Expected to pass."""
        payload = {
            "schema_version": "9.9",
            "event_id": "EV-001-3",
            "event_type": "VEHICLE_TELEMETRY",
            "event_time": "2024-01-15T10:30:00Z",
            "vehicle_id": "EV-001",
            "site_id": "SITE-01",
            "id_tag": "TAG-001",
            "seq": 1,
            "soc_pct": 65.5,
            "battery_temp_c": 28.3,
            "requested_kw": 50.0,
        }
        with self.assertRaises(EventValidationError) as ctx:
            parse_vehicle_event(payload)
        self.assertEqual(ctx.exception.error_type, DlqErrorType.UNKNOWN_SCHEMA_VERSION)


# ===========================================================================
# F6 — Present-but-invalid values mislabeled MISSING_FIELD → need INVALID_VALUE
# ===========================================================================

class TestF6InvalidValueMislabeled(unittest.TestCase):
    """
    soc_pct=150, event_type='WRONG_TYPE', battery_temp_c='hot', seq=1.5
    all raise MISSING_FIELD today. After fix → INVALID_VALUE.
    Also: DlqErrorType.INVALID_VALUE must exist.
    """

    def test_invalid_value_error_type_exists(self) -> None:
        all_values = [e.value for e in DlqErrorType]
        self.assertIn(
            "INVALID_VALUE", all_values,
            f"DlqErrorType.INVALID_VALUE does not exist. Current: {all_values}.",
        )

    def test_soc_pct_out_of_range_is_invalid_value(self) -> None:
        payload = _make_vehicle(event_id="v-bad-soc", t=1_700_000_000.0, seq=1)
        payload["soc_pct"] = 150.0
        try:
            parse_vehicle_event(payload)
            self.fail("Expected EventValidationError for soc_pct=150")
        except EventValidationError as exc:
            self.assertNotEqual(
                exc.error_type, DlqErrorType.MISSING_FIELD,
                f"soc_pct=150 raised MISSING_FIELD; must raise INVALID_VALUE. Got: {exc.error_type}",
            )
            etype = exc.error_type.value if hasattr(exc.error_type, "value") else exc.error_type
            self.assertEqual(etype, "INVALID_VALUE")

    def test_wrong_event_type_is_invalid_value(self) -> None:
        payload = _make_vehicle(event_id="v-bad-type", t=1_700_000_000.0, seq=1)
        payload["event_type"] = "WRONG_TYPE"
        try:
            parse_vehicle_event(payload)
            self.fail("Expected EventValidationError for event_type='WRONG_TYPE'")
        except EventValidationError as exc:
            self.assertNotEqual(exc.error_type, DlqErrorType.MISSING_FIELD,
                                f"event_type='WRONG_TYPE' raised MISSING_FIELD; must raise INVALID_VALUE.")
            etype = exc.error_type.value if hasattr(exc.error_type, "value") else exc.error_type
            self.assertEqual(etype, "INVALID_VALUE")

    def test_non_numeric_temperature_is_invalid_value(self) -> None:
        payload = _make_vehicle(event_id="v-bad-temp", t=1_700_000_000.0, seq=1)
        payload["battery_temp_c"] = "hot"
        try:
            parse_vehicle_event(payload)
            self.fail("Expected EventValidationError for battery_temp_c='hot'")
        except EventValidationError as exc:
            self.assertNotEqual(exc.error_type, DlqErrorType.MISSING_FIELD,
                                f"battery_temp_c='hot' raised MISSING_FIELD; must raise INVALID_VALUE.")
            etype = exc.error_type.value if hasattr(exc.error_type, "value") else exc.error_type
            self.assertEqual(etype, "INVALID_VALUE")

    def test_non_integer_seq_is_invalid_value(self) -> None:
        payload = _make_vehicle(event_id="v-bad-seq", t=1_700_000_000.0, seq=1)
        payload["seq"] = 1.5
        try:
            parse_vehicle_event(payload)
            self.fail("Expected EventValidationError for seq=1.5")
        except EventValidationError as exc:
            self.assertNotEqual(exc.error_type, DlqErrorType.MISSING_FIELD,
                                f"seq=1.5 raised MISSING_FIELD; must raise INVALID_VALUE.")
            etype = exc.error_type.value if hasattr(exc.error_type, "value") else exc.error_type
            self.assertEqual(etype, "INVALID_VALUE")


# ===========================================================================
# F7a — Overlapping scenarios missing from generator
# ===========================================================================

class TestF7OverlappingScenariosMissing(unittest.TestCase):
    def test_overlapping_scenarios_exist_in_generator(self) -> None:
        from generator.scenarios import ScenarioName
        names = {s.value for s in ScenarioName}
        self.assertIn("vehicle_limited_low", names,
                      "ScenarioName.VEHICLE_LIMITED_LOW missing (120/12/11). Required for overlap fixture.")
        self.assertIn("delivery_loss_partial", names,
                      "ScenarioName.DELIVERY_LOSS_PARTIAL missing (variable %). Required for overlap fixture.")


# ===========================================================================
# F7b — Harness hardcodes scenario names instead of ground-truth labels
# ===========================================================================

class TestF7HarnessHardcoded(unittest.TestCase):
    def test_harness_uses_ground_truth_labels_not_scenario_name(self) -> None:
        src = (_ROOT / "harness" / "run_comparison.py").read_text()
        tree = ast.parse(src)
        hardcoded: list[str] = []
        for node in ast.walk(tree):
            if isinstance(node, ast.Assign):
                if isinstance(node.value, ast.Compare):
                    target_names = [t.id for t in ast.walk(node)
                                    if isinstance(t, ast.Name)]
                    if "expected_dispatch" in target_names:
                        hardcoded.append("expected_dispatch = scenario == ...")
                    if "is_stale" in target_names:
                        hardcoded.append("is_stale = scenario in (...)")
        self.assertEqual(
            hardcoded, [],
            f"Harness hardcodes scenario-name logic: {hardcoded}. "
            "Must derive metrics from ground-truth labels attached to each session.",
        )


# ===========================================================================
# F8 — NOC pane depends on FirstTry's baseline_would_dispatch field
# ===========================================================================

class TestF8NocNotIndependent(unittest.TestCase):
    def test_backend_has_independent_baseline_endpoint(self) -> None:
        """
        backend/main.py must expose /baseline_sessions (or /noc) fed by an
        independent BaselineDetector running on raw EVSE events.
        Currently no such route exists.
        """
        src = (_ROOT / "backend" / "main.py").read_text()
        self.assertIn(
            "/baseline_sessions", src,
            "backend/main.py does not define /baseline_sessions (or /noc). "
            "NOC view must come from an independent BaselineDetector fed by raw EVSE "
            "events, not from FirstTry's baseline_would_dispatch field. "
            "Currently /sessions returns baseline_would_dispatch from FirstTry output.",
        )

    def test_backend_runs_independent_baseline_detector_on_raw_evse(self) -> None:
        """
        backend/main.py must instantiate a BaselineDetector that is updated from
        raw EVSE events, independent of the correlate/diagnose pipeline.
        AST-check that BaselineDetector is updated somewhere in the backend
        outside of the assurance event processing path.
        """
        src = (_ROOT / "backend" / "main.py").read_text()
        # After fix: backend must call baseline.update() with raw EVSE delivered_kw.
        # Currently: BaselineDetector is embedded inside SessionStateManager only;
        # backend never calls a standalone BaselineDetector.update() on raw data.
        self.assertIn(
            "baseline_noc", src,
            "backend/main.py does not contain a standalone 'baseline_noc' (or similar) "
            "BaselineDetector instance updated from raw EVSE events. "
            "Currently the NOC column is sourced from FirstTry's baseline_would_dispatch.",
        )


# ===========================================================================
# F9a — SUPPLY_LIMITED HIGH counted as false_dispatches_avoided (contradiction)
# ===========================================================================

class TestF9KpiSupplyLimitedContradiction(unittest.TestCase):
    def test_supply_limited_high_not_counted_as_false_dispatch_avoided(self) -> None:
        """
        SUPPLY_LIMITED HIGH with baseline_would_dispatch=True causes the dispatcher
        to send a ticket (via INVESTIGATE_SUPPLY path). Yet the KPI counts it as
        false_dispatches_avoided. These are contradictory.
        Fix: false_dispatches_avoided requires NOT creates_ticket(event).
        """
        agg = KpiAggregator(window_s=60.0)
        base = 1_700_000_040.0
        ev = AssuranceEvent(
            event_id="s1:1:1", session_id="s1", attempt_id=1, revision=1,
            site_id="site-1", vehicle_id="veh-1", connector_id="conn-1",
            diagnosis="SUPPLY_LIMITED", confidence="HIGH",
            offered_kw=40.0, requested_kw=100.0, delivered_kw=39.0,
            recommended_action="INVESTIGATE_SUPPLY",
            evidence_status="FRESH", baseline_would_dispatch=True,
            event_time=format_iso_utc(base + 5),
            emitted_at=format_iso_utc(base + 6),
        )
        agg.add(ev)
        wins = agg.flush_closed(base + 65.0)
        self.assertEqual(len(wins), 1)
        self.assertEqual(
            wins[0].false_dispatches_avoided, 0,
            f"SUPPLY_LIMITED HIGH counted as false_dispatches_avoided="
            f"{wins[0].false_dispatches_avoided}. "
            "Dispatcher sends a ticket for HIGH-confidence SUPPLY_LIMITED; "
            "this must NOT be counted as an avoided dispatch.",
        )


# ===========================================================================
# F9b — Late event silently dropped (no grace period, no late_dropped counter)
# ===========================================================================

class TestF9KpiGracePeriod(unittest.TestCase):
    def test_late_event_in_grace_period_not_silently_dropped(self) -> None:
        """
        Window [base, base+60). Close at base+60.
        Event: event_time=base+58 (inside window), arrives at base+63 (3 s late).
        Current: add() sees key in _closed → silent return → event lost.
        Fix: KPI_GRACE_S=15 s; events within grace are counted or tracked in late_dropped.
        """
        agg = KpiAggregator(window_s=60.0)
        base = 1_700_000_040.0  # aligned to 60s window boundary
        ev = AssuranceEvent(
            event_id="s2:1:1", session_id="s2", attempt_id=1, revision=1,
            site_id="site-1", vehicle_id="veh-2", connector_id="conn-2",
            diagnosis="HEALTHY", confidence="HIGH",
            offered_kw=120.0, requested_kw=115.0, delivered_kw=114.0,
            recommended_action="NONE", evidence_status="FRESH",
            baseline_would_dispatch=False,
            event_time=format_iso_utc(base + 58),  # inside window
            emitted_at=format_iso_utc(base + 63),  # 3 s after window_end
        )
        agg.flush_closed(base + 60.0)   # closes the window
        agg.add(ev)                      # arrives 3 s late
        wins = agg.flush_closed(base + 75.0)

        late_dropped = getattr(agg, "total_late_dropped", None)
        event_counted = any(w.healthy == 1 for w in wins) if wins else False
        self.assertTrue(
            event_counted or (late_dropped is not None and late_dropped > 0),
            "Late event (3 s after window_end) was silently discarded. "
            "KpiAggregator must implement KPI_GRACE_S=15 s and/or a total_late_dropped counter.",
        )


# ===========================================================================
# F10 — clock_skew_s is dead code in all production callers
# ===========================================================================

class TestF10ClockSkewDeadCode(unittest.TestCase):
    """
    generate_timeline accepts clock_skew_s but no production caller
    (generator/main.py, harness/run_comparison.py, backend/main.py) passes
    a non-zero value. The parameter is effectively dead code.
    """

    def test_at_least_one_production_caller_passes_nonzero_clock_skew(self) -> None:
        production_files = [
            "generator/main.py",
            "harness/run_comparison.py",
            "backend/main.py",
        ]
        nonzero_skew_found = False
        for rel_path in production_files:
            path = _ROOT / rel_path
            if not path.exists():
                continue
            src = path.read_text()
            tree = ast.parse(src)
            for node in ast.walk(tree):
                if not isinstance(node, ast.Call):
                    continue
                is_gt = (
                    (isinstance(node.func, ast.Name) and node.func.id == "generate_timeline")
                    or (isinstance(node.func, ast.Attribute) and node.func.attr == "generate_timeline")
                )
                if not is_gt:
                    continue
                for kw in node.keywords:
                    if kw.arg == "clock_skew_s":
                        # Is it a non-zero literal?
                        if isinstance(kw.value, ast.Constant):
                            if float(kw.value.value) != 0.0:
                                nonzero_skew_found = True
                        else:
                            nonzero_skew_found = True  # variable → assume non-zero

        self.assertTrue(
            nonzero_skew_found,
            "No production caller (generator/main.py, harness/run_comparison.py, "
            "backend/main.py) passes a non-zero clock_skew_s to generate_timeline. "
            "The parameter is dead code; arrival-order jitter is never exercised.",
        )

    def test_mixed_scenario_includes_duplicates_and_out_of_order(self) -> None:
        from generator.scenarios import ScenarioName, build_sessions
        pool: list[str] = []
        for seed in range(50):
            sessions = build_sessions(num_sessions=10, scenario=ScenarioName.MIXED, seed=seed)
            pool.extend(s.scenario.value for s in sessions)
        self.assertIn("duplicates", pool,
                      "MIXED never assigns DUPLICATES across 500 sessions / 50 seeds.")
        self.assertIn("out_of_order", pool,
                      "MIXED never assigns OUT_OF_ORDER across 500 sessions / 50 seeds.")


# ===========================================================================
# F11 — tick() is O(N) in session count
# ===========================================================================

class TestF11TickON(unittest.TestCase):
    """
    tick() iterates every session on every call. At 1,000 sessions it is ~10×
    slower than at 100 sessions. After fix (deadline heap), ratio < 5×.
    """

    def test_tick_cost_sublinear_in_session_count(self) -> None:
        def _measure(n: int) -> float:
            cfg = Config(persistence_s=0.1, freshness_s=5.0)
            mgr = SessionStateManager(cfg)
            t0 = 1_700_000_000.0
            for i in range(n):
                mgr.process_correlated(
                    _make_corr(session_id=f"conn-{i:04d}|tx-{i:04d}",
                               t=t0, vehicle_id=f"veh-{i:04d}"),
                    now=t0,
                )
            # Drain initial persistence emissions before measuring steady-state tick() cost
            mgr.tick(t0 + 0.5)
            start = time.perf_counter()
            for _ in range(20):
                mgr.tick(t0 + 2.0)
            return (time.perf_counter() - start) / 20

        cost_100 = _measure(100)
        cost_1000 = _measure(1000)
        ratio = cost_1000 / max(cost_100, 1e-9)

        self.assertLess(
            ratio, 5.0,
            f"tick() scales O(N): 1000-session cost is {ratio:.1f}× slower than "
            f"100-session cost (cost_100={cost_100*1000:.2f} ms, "
            f"cost_1000={cost_1000*1000:.2f} ms). "
            "Fix: deadline heap or per-session next-check time.",
        )


# ===========================================================================
# F12a — Wall-clock late check DLQs all replay events
# ===========================================================================

class TestF12ReplayDlqAllEvents(unittest.TestCase):
    def test_replay_does_not_dlq_all_events(self) -> None:
        """
        Events from 10 min ago processed now.
        Current: now - event_ts = 600 > late_tolerance_s=30 → ALL go to DLQ.
        Fix: measure lateness against stream watermark → replay accepted.
        """
        cfg = Config(late_tolerance_s=30.0, correlation_window_s=10.0)
        eng = CorrelationEngine(cfg)
        event_ts = 1_700_000_000.0
        process_now = event_ts + 600.0  # 10 min lag

        total_dlq = 0
        for seq in range(1, 4):
            t_ev = event_ts + seq
            res_v = eng.process_vehicle_raw(
                _make_vehicle(event_id=f"replay-v-{seq}", t=t_ev, seq=seq),
                now=process_now,
            )
            res_e = eng.process_evse_raw(
                _make_evse(event_id=f"replay-e-{seq}", t=t_ev, seq=seq),
                now=process_now,
            )
            total_dlq += len(res_v.dlq) + len(res_e.dlq)

        self.assertEqual(
            total_dlq, 0,
            f"Replay of 10-min-old events produced {total_dlq} DLQ records "
            "(LATE_EVENT from wall-clock check). "
            "Fix: use stream watermark (max event_time seen) for lateness, not now.",
        )


# ===========================================================================
# F12b — event_id collision after restart (non-vacuous version)
# ===========================================================================

class TestF12EventIdCollisionOnRestart(unittest.TestCase):
    def test_event_id_includes_epoch_to_prevent_restart_collision(self) -> None:
        """
        Both pre-restart and post-restart managers emit the same session's first
        assurance event. event_id = '{session}:{attempt}:{revision}' collides.
        Fix: include epoch (service start time) → globally unique.

        Non-vacuous: we drive each manager past persistence_s to actually emit.
        """
        cfg = Config(persistence_s=1.0, freshness_s=5.0)
        t0 = 1_700_000_000.0
        t_restart = t0 + 300.0

        def _drive_to_emission(mgr: SessionStateManager, t_start: float) -> list[AssuranceEvent]:
            """Process correlated event twice so held_s > persistence_s → emit."""
            corr1 = _make_corr(t=t_start)
            mgr.process_correlated(corr1, now=t_start)  # sets candidate_since = t_start
            # Second call: different event_ids to update freshness; now > candidate_since + persistence_s
            t2 = t_start + cfg.persistence_s + 0.5
            corr2 = CorrelatedEvent(
                schema_version="1.0",
                session_id=corr1.session_id,
                vehicle_id=corr1.vehicle_id,
                connector_id=corr1.connector_id,
                transaction_id=corr1.transaction_id,
                site_id=corr1.site_id,
                soc_pct=corr1.soc_pct,
                battery_temp_c=corr1.battery_temp_c,
                requested_kw=corr1.requested_kw,
                offered_kw=corr1.offered_kw,
                delivered_kw=corr1.delivered_kw,
                vehicle_event_id="v-new",
                evse_event_id="e-new",
                vehicle_event_time=format_iso_utc(t2),
                evse_event_time=format_iso_utc(t2),
                correlated_at=format_iso_utc(t2),
            )
            return mgr.process_correlated(corr2, now=t2)

        mgr1 = SessionStateManager(cfg)
        mgr2 = SessionStateManager(cfg)  # simulates a restarted process

        evs_before = _drive_to_emission(mgr1, t0)
        evs_after = _drive_to_emission(mgr2, t_restart)

        # Both must have emitted at least one event (non-vacuous)
        self.assertGreater(len(evs_before), 0,
                           "mgr1 emitted 0 events — test is driving the manager wrong.")
        self.assertGreater(len(evs_after), 0,
                           "mgr2 emitted 0 events — test is driving the manager wrong.")

        ids_before = {e.event_id for e in evs_before}
        ids_after = {e.event_id for e in evs_after}
        shared = ids_before & ids_after

        self.assertEqual(
            len(shared), 0,
            f"event_ids collide across restart: {shared}. "
            "Format '{session}:{attempt}:{revision}' resets to same values after restart. "
            "Fix: add epoch component → '{session}:{attempt}:{epoch}:{revision}'.",
        )


# ===========================================================================
# NEW — Faulted EVSE status must map to DELIVERY_LOSS, not SUPPLY_LIMITED
# ===========================================================================

class TestFaultedEvseStatus(unittest.TestCase):
    """
    EVSE status=Faulted with offered=0 / requested=100 / delivered=0.
    Current evaluate_reading: offered(0) < requested(100) - tol(100)=10 → offered < 90, YES;
    abs(delivered(0) - offered(0))=0 <= tol(0)=5 → SUPPLY_LIMITED.
    After fix: Faulted status → DELIVERY_LOSS with evidence_status='EVSE_FAULT_STATUS'.
    """

    def test_evaluate_reading_accepts_evse_status_parameter(self) -> None:
        sig = inspect.signature(evaluate_reading)
        self.assertIn(
            "evse_status", sig.parameters,
            "evaluate_reading() does not accept an 'evse_status' parameter. "
            "Required to distinguish Faulted charger from SUPPLY_LIMITED.",
        )

    def test_faulted_evse_produces_delivery_loss_not_supply_limited(self) -> None:
        """
        When evse_status='Faulted', offered=0/requested=100/delivered=0 must
        return DELIVERY_LOSS with evidence_status='EVSE_FAULT_STATUS'.
        Currently returns SUPPLY_LIMITED (no status awareness).
        """
        try:
            outcome = evaluate_reading(
                offered_kw=0.0, requested_kw=100.0, delivered_kw=0.0,
                vehicle_age_s=0.0, evse_age_s=0.0, freshness_s=5.0,
                evse_status="Faulted",
            )
        except TypeError as exc:
            self.fail(
                f"evaluate_reading raised TypeError: {exc}. "
                "Must accept evse_status='Faulted'."
            )
        self.assertEqual(
            outcome.diagnosis, Diagnosis.DELIVERY_LOSS,
            f"Faulted charger (0/100/0) diagnosed as {outcome.diagnosis}, not DELIVERY_LOSS. "
            "A faulted charger must not be confused with a supply-limited site.",
        )
        self.assertEqual(
            outcome.evidence_status, "EVSE_FAULT_STATUS",
            f"evidence_status should be 'EVSE_FAULT_STATUS', got '{outcome.evidence_status}'.",
        )


# ===========================================================================
# NEW — 11 kW AC charger: 5 kW absolute tolerance masks 36% delivery shortfall
# ===========================================================================

class TestSmallChargerToleranceCap(unittest.TestCase):
    """
    offered=11, requested=11, delivered=7 (36% short).
    tol(11) = max(5, 1.1) = 5.
    ref = min(11,11) = 11. delivered(7) < ref(11) - tol(5) = 6? NO → HEALTHY.
    After fix: cap abs_tol at 25% of max(offered, requested) = 2.75.
    7 < 11 - 2.75 = 8.25 → DELIVERY_LOSS.

    Existing passing cases must not regress:
      120/35/34 → VEHICLE_LIMITED
      120/100/20 → DELIVERY_LOSS
      60/100/58  → SUPPLY_LIMITED
      120/115/114 → HEALTHY
      120/100/118 → UNKNOWN (conflicting)
    """

    def test_11kw_charger_36pct_short_is_delivery_loss_not_healthy(self) -> None:
        outcome = evaluate_reading(
            offered_kw=11.0, requested_kw=11.0, delivered_kw=7.0,
            vehicle_age_s=0.0, evse_age_s=0.0, freshness_s=5.0,
        )
        self.assertEqual(
            outcome.diagnosis, Diagnosis.DELIVERY_LOSS,
            f"11 kW charger with 36% delivery shortfall (7 of 11 kW) diagnosed as "
            f"{outcome.diagnosis}, not DELIVERY_LOSS. "
            "5 kW absolute tolerance is too large for small chargers. "
            "Fix: cap abs_tol at 25% of max(offered, requested).",
        )

    def test_existing_cases_do_not_regress(self) -> None:
        """Guard: original test cases must still pass after adding the cap."""
        cases = [
            (120, 35, 34, Diagnosis.VEHICLE_LIMITED),
            (120, 100, 20, Diagnosis.DELIVERY_LOSS),
            (60, 100, 58, Diagnosis.SUPPLY_LIMITED),
            (120, 115, 114, Diagnosis.HEALTHY),
            (120, 100, 118, Diagnosis.UNKNOWN),
        ]
        for offered, req, delivered, expected in cases:
            outcome = evaluate_reading(
                offered_kw=float(offered), requested_kw=float(req),
                delivered_kw=float(delivered),
                vehicle_age_s=0.0, evse_age_s=0.0, freshness_s=5.0,
            )
            self.assertEqual(
                outcome.diagnosis, expected,
                f"Regression on {offered}/{req}/{delivered}: "
                f"expected {expected}, got {outcome.diagnosis}.",
            )


# ===========================================================================
# NEW — AMBIGUOUS_CORRELATION must be rate-limited to 1 per session per 10 s
# ===========================================================================

class TestAmbiguityDeduplicated(unittest.TestCase):
    """
    Two vehicles match the same (site, tag). Five EVSE events for one session.
    Current code: each EVSE event calls _try_match_evse → 1 AMBIGUOUS DLQ per call → 5 total.
    After fix: at most 1 AMBIGUOUS DLQ per session per 10 s.
    """

    def test_ambiguous_correlation_at_most_once_per_session_per_window(self) -> None:
        cfg = Config(correlation_window_s=10.0, late_tolerance_s=300.0)
        eng = CorrelationEngine(cfg)
        t0 = 1_700_000_000.0

        # Two vehicles, same site and id_tag → ambiguous candidates
        for seq in range(1, 3):
            eng.process_vehicle_raw(
                _make_vehicle(
                    event_id=f"v-{seq}", t=t0, seq=seq,
                    vehicle_id=f"veh-{seq:04d}",
                ),
                now=t0,
            )

        # 5 EVSE events for the same session within 10 s
        total_ambiguous = 0
        for seq in range(1, 6):
            t = t0 + seq
            res = eng.process_evse_raw(
                _make_evse(event_id=f"e-{seq}", t=t, seq=seq,
                           offered_kw=120.0, delivered_kw=20.0),
                now=t,
            )
            total_ambiguous += sum(
                1 for r in res.dlq
                if r.error_type == DlqErrorType.AMBIGUOUS_CORRELATION.value
            )

        self.assertLessEqual(
            total_ambiguous, 1,
            f"Expected at most 1 AMBIGUOUS_CORRELATION DLQ per session in 10 s, "
            f"got {total_ambiguous}. "
            "Current code emits one AMBIGUOUS record per EVSE event arrival.",
        )


if __name__ == "__main__":
    unittest.main()
