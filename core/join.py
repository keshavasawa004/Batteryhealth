"""Two-stream correlation engine (pure Python, no Kafka imports)."""

from __future__ import annotations

import logging
from collections import OrderedDict
from dataclasses import dataclass, field
from typing import Any

from core.config import Config
from core.dedupe import DedupeCache, SeqTracker
from core.schemas import (
    CorrelatedEvent,
    DlqErrorType,
    DlqRecord,
    EventValidationError,
    EvseTelemetry,
    VehicleTelemetry,
    decode_json_bytes,
    format_iso_utc,
    make_dlq_record,
    parse_evse_event,
    parse_vehicle_event,
)

_log = logging.getLogger(__name__)

# Rate-limit: at most one OUT_OF_ORDER DLQ record per entity per this many seconds
_OOO_RATE_LIMIT_S: float = 10.0
# Rate-limit: at most one AMBIGUOUS_CORRELATION DLQ record per session per this many seconds
_AMBIGUOUS_RATE_LIMIT_S: float = 10.0


@dataclass
class CorrelationResult:
    correlated: list[CorrelatedEvent] = field(default_factory=list)
    dlq: list[DlqRecord] = field(default_factory=list)
    duplicates_dropped: int = 0
    out_of_order_dropped: int = 0


class CorrelationEngine:
    """Correlates independent VEHICLE_TELEMETRY and EVSE_TELEMETRY streams.

    State is bounded and TTL-evicted. Designed for single-instance execution
    across both raw topics because they are keyed differently.
    """

    def __init__(self, config: Config | None = None) -> None:
        self.config = config or Config()
        self._seen_vehicle = DedupeCache(
            max_size=self.config.dedupe_max_size,
            ttl_s=self.config.dedupe_ttl_s,
        )
        self._seen_evse = DedupeCache(
            max_size=self.config.dedupe_max_size,
            ttl_s=self.config.dedupe_ttl_s,
        )
        self._seq_vehicle = SeqTracker(
            max_entities=self.config.dedupe_max_size,
            ttl_s=self.config.state_ttl_s,
        )
        self._seq_evse = SeqTracker(
            max_entities=self.config.dedupe_max_size,
            ttl_s=self.config.state_ttl_s,
        )

        # (site_id, id_tag) -> OrderedDict[vehicle_id, (VehicleTelemetry, received_at)]
        self._latest_vehicle: dict[tuple[str, str], OrderedDict[str, tuple[VehicleTelemetry, float]]] = {}
        # connector_id -> (EvseTelemetry, received_at)
        self._latest_evse: OrderedDict[str, tuple[EvseTelemetry, float]] = OrderedDict()
        # session_id -> (vehicle_id, connector_id, transaction_id, updated_at)
        self._bindings: OrderedDict[str, tuple[str, str, str, float]] = OrderedDict()
        # vehicle_id -> set[session_id]
        self._vehicle_sessions: dict[str, set[str]] = {}
        # session_id -> (EvseTelemetry, first_seen_at)   ← first_seen_at never refreshed
        self._pending_evse: OrderedDict[str, tuple[EvseTelemetry, float]] = OrderedDict()

        # Rate-limit state
        # entity_key -> last_ooo_dlq_time
        self._ooo_last_emitted: dict[Any, float] = {}
        # session_id -> last_ambiguous_dlq_time
        self._ambiguous_last_emitted: dict[str, float] = {}
        # Stream watermarks (max event_ts seen per entity) for replay-safe lateness checks
        self._watermark_vehicle: dict[str, float] = {}
        self._watermark_evse: dict[str, float] = {}

        # Metrics
        self.total_duplicates_dropped = 0
        self.total_out_of_order_dropped = 0

    def process_vehicle_raw(
        self,
        raw_payload: bytes | str | dict[str, Any],
        now: float,
        source_topic: str | None = None,
    ) -> CorrelationResult:
        topic = source_topic or self.config.topic_vehicle_raw
        res = CorrelationResult()
        try:
            data = raw_payload if isinstance(raw_payload, dict) else decode_json_bytes(raw_payload)
            event = parse_vehicle_event(data)
        except EventValidationError as exc:
            payload_repr = raw_payload if isinstance(raw_payload, (dict, str)) else raw_payload.decode("utf-8", errors="replace")
            res.dlq.append(
                make_dlq_record(
                    original_payload=payload_repr,
                    source_topic=topic,
                    error_type=exc.error_type,
                    error_message=exc.message,
                    now=now,
                )
            )
            return res
        return self.process_vehicle(event, now=now, source_topic=topic)

    def process_evse_raw(
        self,
        raw_payload: bytes | str | dict[str, Any],
        now: float,
        source_topic: str | None = None,
    ) -> CorrelationResult:
        topic = source_topic or self.config.topic_evse_raw
        res = CorrelationResult()
        try:
            data = raw_payload if isinstance(raw_payload, dict) else decode_json_bytes(raw_payload)
            event = parse_evse_event(data)
        except EventValidationError as exc:
            payload_repr = raw_payload if isinstance(raw_payload, (dict, str)) else raw_payload.decode("utf-8", errors="replace")
            res.dlq.append(
                make_dlq_record(
                    original_payload=payload_repr,
                    source_topic=topic,
                    error_type=exc.error_type,
                    error_message=exc.message,
                    now=now,
                )
            )
            return res
        return self.process_evse(event, now=now, source_topic=topic)

    def process_vehicle(
        self,
        event: VehicleTelemetry,
        now: float,
        source_topic: str | None = None,
    ) -> CorrelationResult:
        topic = source_topic or self.config.topic_vehicle_raw
        res = CorrelationResult()

        if self._seen_vehicle.seen_or_add(event.event_id, now):
            res.duplicates_dropped += 1
            self.total_duplicates_dropped += 1
            return res

        wm = self._watermark_vehicle.get(event.vehicle_id, event.event_ts)
        new_wm = max(wm, event.event_ts)
        if new_wm - event.event_ts > self.config.late_tolerance_s:
            res.dlq.append(
                make_dlq_record(
                    original_payload=event.to_dict(),
                    source_topic=topic,
                    error_type=DlqErrorType.LATE_EVENT,
                    error_message=f"Vehicle event lag {new_wm - event.event_ts:.2f}s behind watermark exceeds late tolerance {self.config.late_tolerance_s}s",
                    now=now,
                )
            )
            return res
        self._watermark_vehicle[event.vehicle_id] = new_wm

        accepted, reason = self._seq_vehicle.check_and_update(event.vehicle_id, event.seq, event.event_ts, now=now)
        if not accepted:
            res.out_of_order_dropped += 1
            self.total_out_of_order_dropped += 1
            last_emit = self._ooo_last_emitted.get(event.vehicle_id, 0.0)
            if now - last_emit >= _OOO_RATE_LIMIT_S:
                self._ooo_last_emitted[event.vehicle_id] = now
                res.dlq.append(
                    make_dlq_record(
                        original_payload=event.to_dict(),
                        source_topic=topic,
                        error_type=DlqErrorType.OUT_OF_ORDER,
                        error_message=f"Out-of-order vehicle event: seq={event.seq}, reason={reason}",
                        now=now,
                    )
                )
            return res

        tag_key = (event.site_id, event.id_tag)
        bucket = self._latest_vehicle.setdefault(tag_key, OrderedDict())
        bucket[event.vehicle_id] = (event, now)
        bucket.move_to_end(event.vehicle_id)
        while len(bucket) > self.config.max_candidates_per_tag:
            bucket.popitem(last=False)

        # 1. Try to resolve any pending EVSE waiting on this (site_id, id_tag)
        resolved_sessions: list[str] = []
        emitted_sessions: set[str] = set()
        for pending_sid, (pending_evse, pending_rx) in list(self._pending_evse.items()):
            if (pending_evse.site_id, pending_evse.id_tag) != tag_key:
                continue
            # Use the age of the pending EVSE vs now, not event_ts vs event_ts
            if abs(pending_evse.event_ts - event.event_ts) <= self.config.correlation_window_s:
                corr, dlq = self._try_match_evse(pending_evse, now, self.config.topic_evse_raw)
                if corr is not None:
                    res.correlated.append(corr)
                    emitted_sessions.add(corr.session_id)
                    resolved_sessions.append(pending_sid)
                elif dlq is not None:
                    res.dlq.append(dlq)
                    resolved_sessions.append(pending_sid)
                # else: still no candidates — leave pending, do not mark resolved
        for pending_sid in resolved_sessions:
            self._pending_evse.pop(pending_sid, None)

        # 2. If vehicle is already bound to an active session, pair with latest EVSE for that connector
        for sess_id in list(self._vehicle_sessions.get(event.vehicle_id, ())):
            if sess_id in emitted_sessions:
                continue
            binding = self._bindings.get(sess_id)
            if binding is None or binding[0] != event.vehicle_id:
                continue
            _, conn_id, tx_id, _ = binding
            evse_entry = self._latest_evse.get(conn_id)
            if evse_entry is None:
                continue
            evse_ev, _ = evse_entry
            if evse_ev.transaction_id != tx_id or evse_ev.site_id != event.site_id:
                continue
            if abs(evse_ev.event_ts - event.event_ts) <= self.config.correlation_window_s:
                self._bindings[sess_id] = (event.vehicle_id, conn_id, tx_id, now)
                self._bindings.move_to_end(sess_id)
                res.correlated.append(self._build_correlated(sess_id, event, evse_ev, now))

        return res

    def process_evse(
        self,
        event: EvseTelemetry,
        now: float,
        source_topic: str | None = None,
    ) -> CorrelationResult:
        topic = source_topic or self.config.topic_evse_raw
        res = CorrelationResult()

        if self._seen_evse.seen_or_add(event.event_id, now):
            res.duplicates_dropped += 1
            self.total_duplicates_dropped += 1
            return res

        wm = self._watermark_evse.get(event.connector_id, event.event_ts)
        new_wm = max(wm, event.event_ts)
        if new_wm - event.event_ts > self.config.late_tolerance_s:
            res.dlq.append(
                make_dlq_record(
                    original_payload=event.to_dict(),
                    source_topic=topic,
                    error_type=DlqErrorType.LATE_EVENT,
                    error_message=f"EVSE event lag {new_wm - event.event_ts:.2f}s behind watermark exceeds late tolerance {self.config.late_tolerance_s}s",
                    now=now,
                )
            )
            return res
        self._watermark_evse[event.connector_id] = new_wm

        accepted, reason = self._seq_evse.check_and_update(event.connector_id, event.seq, event.event_ts, now=now)
        if not accepted:
            res.out_of_order_dropped += 1
            self.total_out_of_order_dropped += 1
            last_emit = self._ooo_last_emitted.get(event.connector_id, 0.0)
            if now - last_emit >= _OOO_RATE_LIMIT_S:
                self._ooo_last_emitted[event.connector_id] = now
                res.dlq.append(
                    make_dlq_record(
                        original_payload=event.to_dict(),
                        source_topic=topic,
                        error_type=DlqErrorType.OUT_OF_ORDER,
                        error_message=f"Out-of-order EVSE event: seq={event.seq}, reason={reason}",
                        now=now,
                    )
                )
            return res

        self._latest_evse[event.connector_id] = (event, now)
        self._latest_evse.move_to_end(event.connector_id)

        session_id = f"{event.connector_id}|{event.transaction_id}"
        corr, dlq_rec = self._try_match_evse(event, now, topic)
        if corr is not None:
            self._pending_evse.pop(session_id, None)
            res.correlated.append(corr)
        elif dlq_rec is not None:
            self._pending_evse.pop(session_id, None)
            res.dlq.append(dlq_rec)
        else:
            # 0 candidates: hold until correlation window expires.
            # Only set first_seen_at on the FIRST arrival for this session.
            if session_id not in self._pending_evse:
                self._pending_evse[session_id] = (event, now)
                self._pending_evse.move_to_end(session_id)
            else:
                # Update the stored EVSE to the latest event but keep first_seen_at
                _, first_seen_at = self._pending_evse[session_id]
                self._pending_evse[session_id] = (event, first_seen_at)
                self._pending_evse.move_to_end(session_id)

        return res

    def _try_match_evse(
        self,
        evse: EvseTelemetry,
        now: float,
        source_topic: str,
    ) -> tuple[CorrelatedEvent | None, DlqRecord | None]:
        session_id = f"{evse.connector_id}|{evse.transaction_id}"
        tag_key = (evse.site_id, evse.id_tag)
        bucket = self._latest_vehicle.get(tag_key, {})

        # If already bound, look up the bound vehicle
        existing = self._bindings.get(session_id)
        if existing is not None:
            bound_vid = existing[0]
            veh_entry = bucket.get(bound_vid)
            if veh_entry is not None:
                veh, _ = veh_entry
                if abs(evse.event_ts - veh.event_ts) <= self.config.correlation_window_s:
                    self._bindings[session_id] = (bound_vid, evse.connector_id, evse.transaction_id, now)
                    self._bindings.move_to_end(session_id)
                    return self._build_correlated(session_id, veh, evse, now), None
            return None, None

        candidates: list[VehicleTelemetry] = []
        for veh, _ in bucket.values():
            if abs(evse.event_ts - veh.event_ts) <= self.config.correlation_window_s:
                candidates.append(veh)

        if len(candidates) == 1:
            veh = candidates[0]
            self._bindings[session_id] = (veh.vehicle_id, evse.connector_id, evse.transaction_id, now)
            self._bindings.move_to_end(session_id)
            self._vehicle_sessions.setdefault(veh.vehicle_id, set()).add(session_id)
            return self._build_correlated(session_id, veh, evse, now), None

        if len(candidates) > 1:
            # Rate-limit: at most 1 AMBIGUOUS DLQ per session per 10 s
            last_emit = self._ambiguous_last_emitted.get(session_id, 0.0)
            if now - last_emit < _AMBIGUOUS_RATE_LIMIT_S:
                return None, None
            self._ambiguous_last_emitted[session_id] = now
            vids = ", ".join(c.vehicle_id for c in candidates)
            return None, make_dlq_record(
                original_payload=evse.to_dict(),
                source_topic=source_topic,
                error_type=DlqErrorType.AMBIGUOUS_CORRELATION,
                error_message=f"Multiple vehicle candidates ({vids}) matched ({evse.site_id}, {evse.id_tag}) within {self.config.correlation_window_s}s",
                now=now,
            )

        return None, None

    def _build_correlated(
        self,
        session_id: str,
        veh: VehicleTelemetry,
        evse: EvseTelemetry,
        now: float,
    ) -> CorrelatedEvent:
        return CorrelatedEvent(
            schema_version=veh.schema_version,
            session_id=session_id,
            vehicle_id=veh.vehicle_id,
            connector_id=evse.connector_id,
            transaction_id=evse.transaction_id,
            site_id=evse.site_id,
            soc_pct=veh.soc_pct,
            battery_temp_c=veh.battery_temp_c,
            requested_kw=veh.requested_kw,
            offered_kw=evse.offered_kw,
            delivered_kw=evse.delivered_kw,
            vehicle_event_id=veh.event_id,
            evse_event_id=evse.event_id,
            vehicle_event_time=veh.event_time,
            evse_event_time=evse.event_time,
            correlated_at=format_iso_utc(now),
            evse_status=evse.status,
        )

    def tick(self, now: float) -> CorrelationResult:
        """Expire unresolved pending EVSE events and evict stale state."""
        res = CorrelationResult()
        expired_pending: list[str] = []
        for session_id, (evse, first_seen_at) in list(self._pending_evse.items()):
            if now - first_seen_at > self.config.correlation_window_s:
                expired_pending.append(session_id)
                res.dlq.append(
                    make_dlq_record(
                        original_payload=evse.to_dict(),
                        source_topic=self.config.topic_evse_raw,
                        error_type=DlqErrorType.UNRESOLVED_CORRELATION,
                        error_message=f"No unique vehicle matched ({evse.site_id}, {evse.id_tag}) within {self.config.correlation_window_s}s",
                        now=now,
                    )
                )
                # Emit a marker CorrelatedEvent so diagnose can produce a NO_VEHICLE_TELEMETRY
                # UNKNOWN assurance event (F2b).
                marker = CorrelatedEvent(
                    schema_version="1.0",
                    session_id=session_id,
                    vehicle_id="UNRESOLVED",
                    connector_id=evse.connector_id,
                    transaction_id=evse.transaction_id,
                    site_id=evse.site_id,
                    soc_pct=0.0,
                    battery_temp_c=0.0,
                    requested_kw=0.0,
                    offered_kw=evse.offered_kw,
                    delivered_kw=evse.delivered_kw,
                    vehicle_event_id="",
                    evse_event_id=evse.event_id,
                    vehicle_event_time=evse.event_time,
                    evse_event_time=evse.event_time,
                    correlated_at=format_iso_utc(now),
                    evse_status=evse.status,
                    no_vehicle_marker=True,
                )
                res.correlated.append(marker)
        for session_id in expired_pending:
            self._pending_evse.pop(session_id, None)

        # Evict TTL-expired state
        cutoff = now - self.config.state_ttl_s
        for tag_key in list(self._latest_vehicle.keys()):
            bucket = self._latest_vehicle[tag_key]
            for vid in list(bucket.keys()):
                if bucket[vid][1] <= cutoff:
                    bucket.pop(vid, None)
            if not bucket:
                self._latest_vehicle.pop(tag_key, None)

        for conn_id in list(self._latest_evse.keys()):
            if self._latest_evse[conn_id][1] <= cutoff:
                self._latest_evse.pop(conn_id, None)

        for sess_id in list(self._bindings.keys()):
            vid, _, _, updated_at = self._bindings[sess_id]
            if updated_at <= cutoff:
                self._bindings.pop(sess_id, None)
                if vid in self._vehicle_sessions:
                    self._vehicle_sessions[vid].discard(sess_id)
                    if not self._vehicle_sessions[vid]:
                        self._vehicle_sessions.pop(vid, None)

        self._seen_vehicle.evict_expired(now)
        self._seen_evse.evict_expired(now)
        return res

    @property
    def state_counts(self) -> dict[str, int]:
        return {
            "vehicle_buckets": len(self._latest_vehicle),
            "evse_latest": len(self._latest_evse),
            "bindings": len(self._bindings),
            "pending_evse": len(self._pending_evse),
        }
