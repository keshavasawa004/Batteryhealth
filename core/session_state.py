"""Per-session persistence, revision tracking, and silent-stream stale ticks (pure Python)."""

from __future__ import annotations

import heapq
import logging
import time
import uuid
from dataclasses import dataclass

from core.baseline import BaselineDetector
from core.config import Config
from core.rules import Action, Diagnosis, RuleOutcome, evaluate_reading
from core.schemas import (
    AssuranceEvent,
    CorrelatedEvent,
    format_iso_utc,
    parse_iso_utc,
)

_log = logging.getLogger(__name__)

# EVSE statuses that signal the charging session has ended.
# When one is seen, the session is marked closed: no further stale checks.
TERMINAL_EVSE_STATUSES: frozenset[str] = frozenset({
    "available",
    "finishing",
    "finished",
    "completed",
    "unavailable",
})


@dataclass
class _SessionTracker:
    session_id: str
    site_id: str
    vehicle_id: str
    connector_id: str
    transaction_id: str
    attempt_id: int
    revision: int = 0
    last_vehicle_seen_at: float = 0.0
    last_evse_seen_at: float = 0.0
    last_vehicle_event_id: str = ""
    last_evse_event_id: str = ""
    last_event_time: str = ""
    offered_kw: float = 0.0
    requested_kw: float = 0.0
    delivered_kw: float = 0.0
    candidate_diagnosis: Diagnosis | None = None
    candidate_since: float | None = None
    emitted_diagnosis: Diagnosis | None = None
    emitted_evidence: str | None = None
    emitted_confidence: str | None = None
    last_evse_status: str = "Charging"
    closed: bool = False  # True when terminal EVSE status received
    next_check_at: float = float("inf")


class SessionStateManager:
    """Manages per-session diagnosis persistence, revisions, and silent-stream stale detection."""

    def __init__(self, config: Config | None = None) -> None:
        self.config = config or Config()
        self._epoch = f"{int(time.time())}-{uuid.uuid4().hex[:6]}"
        self._sessions: dict[str, _SessionTracker] = {}
        # Min-heap of (next_check_at, session_id) for O(log N) tick()
        self._heap: list[tuple[float, str]] = []
        # (connector_id, vehicle_id) -> (last_transaction_id, attempt_id)
        self._attempts: dict[tuple[str, str], tuple[str, int]] = {}
        self._baseline = BaselineDetector(
            threshold_kw=self.config.baseline_x_kw,
            duration_s=self.config.baseline_y_s,
        )

    def _schedule_next(self, st: _SessionTracker, now: float) -> None:
        """Compute next deadline for `st` and push onto min-heap."""
        if st.closed:
            st.next_check_at = float("inf")
            return
        last_seen = max(st.last_vehicle_seen_at, st.last_evse_seen_at)
        ttl_at = last_seen + self.config.state_ttl_s
        min_seen = min(st.last_vehicle_seen_at, st.last_evse_seen_at)
        stale_at = min_seen + self.config.freshness_s

        # If already stale, UNKNOWN was emitted immediately; next check is TTL eviction
        if stale_at <= now:
            deadline = ttl_at
        else:
            deadline = min(stale_at, ttl_at)
            if st.candidate_since is not None:
                if st.emitted_diagnosis != st.candidate_diagnosis:
                    deadline = min(deadline, st.candidate_since + self.config.persistence_s)
                elif st.emitted_confidence != "HIGH":
                    deadline = min(deadline, st.candidate_since + 2.0 * self.config.persistence_s)

        if deadline < float("inf"):
            st.next_check_at = deadline
            heapq.heappush(self._heap, (deadline, st.session_id))

    def process_correlated(self, event: CorrelatedEvent, now: float) -> list[AssuranceEvent]:
        # --- F2b: Handle EVSE-only marker record (no vehicle telemetry) ---
        if event.no_vehicle_marker:
            return self._handle_no_vehicle_marker(event, now)

        pair_key = (event.connector_id, event.vehicle_id)
        prev_attempt = self._attempts.get(pair_key)
        if prev_attempt is None:
            attempt_id = 1
        elif prev_attempt[0] != event.transaction_id:
            attempt_id = prev_attempt[1] + 1
        else:
            attempt_id = prev_attempt[1]
        self._attempts[pair_key] = (event.transaction_id, attempt_id)

        st = self._sessions.get(event.session_id)
        if st is None:
            st = _SessionTracker(
                session_id=event.session_id,
                site_id=event.site_id,
                vehicle_id=event.vehicle_id,
                connector_id=event.connector_id,
                transaction_id=event.transaction_id,
                attempt_id=attempt_id,
                last_vehicle_seen_at=now,
                last_evse_seen_at=now,
            )
            self._sessions[event.session_id] = st

        if st.closed:
            # Session already ended; ignore further events
            return []

        # --- F3: Terminal EVSE status closes the session ---
        evse_status = getattr(event, "evse_status", "Charging")
        if evse_status.lower() in TERMINAL_EVSE_STATUSES:
            _log.debug(
                "Session %s closed by terminal EVSE status %r", event.session_id, evse_status
            )
            st.closed = True
            return []

        # Update per-source freshness timestamps only when that source actually produced a new event_id.
        # IMPORTANT: on the very first correlated event the IDs are "" so always update.
        if event.vehicle_event_id != st.last_vehicle_event_id:
            st.last_vehicle_seen_at = now
            st.last_vehicle_event_id = event.vehicle_event_id
        if event.evse_event_id != st.last_evse_event_id:
            st.last_evse_seen_at = now
            st.last_evse_event_id = event.evse_event_id

        st.offered_kw = event.offered_kw
        st.requested_kw = event.requested_kw
        st.delivered_kw = event.delivered_kw
        st.last_evse_status = evse_status

        # Use the latest of the two source event timestamps as the reading's event_time
        v_ts = parse_iso_utc(event.vehicle_event_time, "vehicle_event_time")
        e_ts = parse_iso_utc(event.evse_event_time, "evse_event_time")
        st.last_event_time = event.vehicle_event_time if v_ts >= e_ts else event.evse_event_time

        self._baseline.update(event.session_id, event.delivered_kw, now)
        emitted = self._evaluate_and_maybe_emit(st, now)
        self._schedule_next(st, now)
        return emitted

    def _handle_no_vehicle_marker(self, event: CorrelatedEvent, now: float) -> list[AssuranceEvent]:
        """Emit a single UNKNOWN assurance event for an EVSE-only session (F2b)."""
        session_id = event.session_id
        st = self._sessions.get(session_id)
        # Only emit once per session
        if st is not None and st.emitted_evidence == "NO_VEHICLE_TELEMETRY":
            return []

        # Create a minimal tracker just to hold the revision counter
        if st is None:
            st = _SessionTracker(
                session_id=session_id,
                site_id=event.site_id,
                vehicle_id="UNRESOLVED",
                connector_id=event.connector_id,
                transaction_id=event.transaction_id,
                attempt_id=1,
                last_vehicle_seen_at=now,
                last_evse_seen_at=now,
                offered_kw=event.offered_kw,
                delivered_kw=event.delivered_kw,
                last_event_time=event.evse_event_time,
                closed=True,
            )
            self._sessions[session_id] = st

        self._baseline.update(session_id, event.delivered_kw, now)
        outcome = RuleOutcome(
            diagnosis=Diagnosis.UNKNOWN,
            recommended_action=Action.NONE,
            evidence_status="NO_VEHICLE_TELEMETRY",
        )
        return [self._emit(st, outcome, confidence="LOW", now=now)]

    def tick(self, now: float) -> list[AssuranceEvent]:
        """Re-evaluate only sessions whose next deadline <= now (O(log N) per due session)."""
        emitted: list[AssuranceEvent] = []
        cutoff = now - self.config.state_ttl_s
        while self._heap and self._heap[0][0] <= now:
            deadline, sid = heapq.heappop(self._heap)
            st = self._sessions.get(sid)
            if st is None or st.closed or deadline != st.next_check_at:
                continue
            last_seen = max(st.last_vehicle_seen_at, st.last_evse_seen_at)
            if last_seen <= cutoff:
                self._sessions.pop(sid, None)
                self._baseline.evict_session(sid)
                continue
            emitted.extend(self._evaluate_and_maybe_emit(st, now))
            self._schedule_next(st, now)
        return emitted

    def _evaluate_and_maybe_emit(self, st: _SessionTracker, now: float) -> list[AssuranceEvent]:
        veh_age = now - st.last_vehicle_seen_at
        evse_age = now - st.last_evse_seen_at

        outcome: RuleOutcome = evaluate_reading(
            offered_kw=st.offered_kw,
            requested_kw=st.requested_kw,
            delivered_kw=st.delivered_kw,
            vehicle_age_s=veh_age,
            evse_age_s=evse_age,
            freshness_s=self.config.freshness_s,
            min_tol_kw=self.config.min_tol_kw,
            rel_tol=self.config.rel_tol,
            evse_status=st.last_evse_status,
        )

        # Stale or conflicting evidence emits UNKNOWN immediately (never holds a stale diagnosis).
        # Reset candidate so if data freshens we do NOT carry over the stale candidate_since.
        if outcome.diagnosis == Diagnosis.UNKNOWN and outcome.evidence_status in (
            "STALE_VEHICLE",
            "STALE_EVSE",
            "STALE_BOTH",
            "CONFLICTING",
        ):
            st.candidate_diagnosis = Diagnosis.UNKNOWN
            st.candidate_since = now
            if (
                st.emitted_diagnosis != Diagnosis.UNKNOWN
                or st.emitted_evidence != outcome.evidence_status
            ):
                return [self._emit(st, outcome, confidence="LOW", now=now)]
            return []

        # Persistence tracking for candidate diagnoses
        if st.candidate_diagnosis != outcome.diagnosis:
            st.candidate_diagnosis = outcome.diagnosis
            st.candidate_since = now

        # Guard: candidate_since should never be None here (the UNKNOWN branch above sets it),
        # but be safe to avoid a None-arithmetic crash on first evaluation.
        held_s = now - (st.candidate_since if st.candidate_since is not None else now)
        if held_s < self.config.persistence_s:
            return []

        if outcome.diagnosis == Diagnosis.UNKNOWN:
            confidence = "LOW"
        elif held_s >= 2.0 * self.config.persistence_s:
            confidence = "HIGH"
        else:
            confidence = "MEDIUM"

        # Emit on first diagnosis, diagnosis change, or confidence upgrade (MEDIUM -> HIGH)
        if st.emitted_diagnosis != outcome.diagnosis or (
            st.emitted_diagnosis == outcome.diagnosis
            and st.emitted_confidence != confidence
            and confidence == "HIGH"
        ):
            return [self._emit(st, outcome, confidence=confidence, now=now)]

        return []

    def _emit(
        self,
        st: _SessionTracker,
        outcome: RuleOutcome,
        *,
        confidence: str,
        now: float,
    ) -> AssuranceEvent:
        st.revision += 1
        st.emitted_diagnosis = outcome.diagnosis
        st.emitted_evidence = outcome.evidence_status
        st.emitted_confidence = confidence

        event_id = f"{st.session_id}:{st.attempt_id}:{self._epoch}:{st.revision}"
        return AssuranceEvent(
            event_id=event_id,
            session_id=st.session_id,
            attempt_id=st.attempt_id,
            revision=st.revision,
            site_id=st.site_id,
            vehicle_id=st.vehicle_id,
            connector_id=st.connector_id,
            diagnosis=outcome.diagnosis.value,
            confidence=confidence,
            offered_kw=st.offered_kw,
            requested_kw=st.requested_kw,
            delivered_kw=st.delivered_kw,
            recommended_action=outcome.recommended_action.value,
            evidence_status=outcome.evidence_status,
            baseline_would_dispatch=self._baseline.would_dispatch(st.session_id),
            event_time=st.last_event_time or format_iso_utc(now),
            emitted_at=format_iso_utc(now),
        )

    @property
    def active_session_count(self) -> int:
        return len(self._sessions)
