"""Event schemas, validation, and DLQ error mapping (pure Python, no Kafka imports)."""

from __future__ import annotations

import json
import math
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from enum import Enum
from typing import Any

SUPPORTED_SCHEMA_VERSION = "1.0"


class DlqErrorType(str, Enum):
    MISSING_FIELD = "MISSING_FIELD"
    INVALID_VALUE = "INVALID_VALUE"
    INVALID_POWER = "INVALID_POWER"
    INVALID_TIMESTAMP = "INVALID_TIMESTAMP"
    UNKNOWN_SCHEMA_VERSION = "UNKNOWN_SCHEMA_VERSION"
    UNRESOLVED_CORRELATION = "UNRESOLVED_CORRELATION"
    AMBIGUOUS_CORRELATION = "AMBIGUOUS_CORRELATION"
    OUT_OF_ORDER = "OUT_OF_ORDER"
    TICKET_DELIVERY_FAILED = "TICKET_DELIVERY_FAILED"
    LATE_EVENT = "LATE_EVENT"
    INVALID_JSON = "INVALID_JSON"


class EventValidationError(ValueError):
    """Typed validation error that maps directly to a DLQ error_type."""

    def __init__(self, error_type: DlqErrorType, message: str) -> None:
        super().__init__(message)
        self.error_type = error_type
        self.message = message


def parse_iso_utc(value: Any, field_name: str = "event_time") -> float:
    """Parse an ISO-8601 UTC timestamp string into Unix epoch seconds."""
    if not isinstance(value, str) or not value.strip():
        raise EventValidationError(
            DlqErrorType.INVALID_TIMESTAMP,
            f"{field_name} must be a non-empty ISO-8601 string",
        )
    raw = value.strip()
    if raw.endswith("Z"):
        raw = raw[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(raw)
    except ValueError as exc:
        raise EventValidationError(
            DlqErrorType.INVALID_TIMESTAMP,
            f"Invalid ISO-8601 timestamp for {field_name}: {value!r}",
        ) from exc
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.timestamp()


def format_iso_utc(epoch_s: float) -> str:
    return datetime.fromtimestamp(epoch_s, tz=timezone.utc).isoformat().replace("+00:00", "Z")


def _require_str(data: dict[str, Any], key: str) -> str:
    if key not in data or data[key] is None:
        raise EventValidationError(DlqErrorType.MISSING_FIELD, f"Missing required field: {key}")
    val = data[key]
    if not isinstance(val, str) or not val.strip():
        raise EventValidationError(DlqErrorType.MISSING_FIELD, f"Field {key} must be a non-empty string")
    return val.strip()


def _require_int(data: dict[str, Any], key: str) -> int:
    if key not in data or data[key] is None:
        raise EventValidationError(DlqErrorType.MISSING_FIELD, f"Missing required field: {key}")
    val = data[key]
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        raise EventValidationError(DlqErrorType.INVALID_VALUE, f"Field {key} must be an integer")
    if int(val) != val:
        raise EventValidationError(DlqErrorType.INVALID_VALUE, f"Field {key} must be an integer (got {val!r})")
    return int(val)


def _require_non_neg_float(data: dict[str, Any], key: str, *, power: bool = False) -> float:
    if key not in data or data[key] is None:
        raise EventValidationError(DlqErrorType.MISSING_FIELD, f"Missing required field: {key}")
    val = data[key]
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        err_type = DlqErrorType.INVALID_POWER if power else DlqErrorType.MISSING_FIELD
        raise EventValidationError(err_type, f"Field {key} must be numeric")
    fval = float(val)
    if not math.isfinite(fval) or fval < 0.0:
        err_type = DlqErrorType.INVALID_POWER if power else DlqErrorType.MISSING_FIELD
        raise EventValidationError(err_type, f"Field {key} must be finite and >= 0 (got {val!r})")
    return fval


def _require_float(data: dict[str, Any], key: str) -> float:
    if key not in data or data[key] is None:
        raise EventValidationError(DlqErrorType.MISSING_FIELD, f"Missing required field: {key}")
    val = data[key]
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        raise EventValidationError(DlqErrorType.INVALID_VALUE, f"Field {key} must be numeric")
    fval = float(val)
    if not math.isfinite(fval):
        raise EventValidationError(DlqErrorType.INVALID_VALUE, f"Field {key} must be finite")
    return fval


def _check_schema_version(data: dict[str, Any]) -> str:
    raw = data.get("schema_version")
    if raw is None:
        raise EventValidationError(DlqErrorType.MISSING_FIELD, "Missing required field: schema_version")
    # Accept int 1 or strings "1" / "1.0" as the current version
    if isinstance(raw, bool):
        raise EventValidationError(DlqErrorType.UNKNOWN_SCHEMA_VERSION, f"Unsupported schema_version: {raw!r}")
    if isinstance(raw, int) and raw == 1:
        return SUPPORTED_SCHEMA_VERSION
    if isinstance(raw, str) and raw.strip() in ("1", "1.0"):
        return SUPPORTED_SCHEMA_VERSION
    if isinstance(raw, (int, float, str)):
        raise EventValidationError(
            DlqErrorType.UNKNOWN_SCHEMA_VERSION,
            f"Unsupported schema_version: {raw!r} (expected {SUPPORTED_SCHEMA_VERSION!r})",
        )
    raise EventValidationError(DlqErrorType.MISSING_FIELD, "schema_version must be a string or integer")


def decode_json_bytes(raw: bytes | str) -> dict[str, Any]:
    if isinstance(raw, bytes):
        try:
            text = raw.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise EventValidationError(DlqErrorType.INVALID_JSON, f"Invalid UTF-8 payload: {exc}") from exc
    elif isinstance(raw, str):
        text = raw
    else:
        raise EventValidationError(DlqErrorType.INVALID_JSON, "Payload must be bytes or str")
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError as exc:
        raise EventValidationError(DlqErrorType.INVALID_JSON, f"Malformed JSON: {exc}") from exc
    if not isinstance(parsed, dict):
        raise EventValidationError(DlqErrorType.INVALID_JSON, "JSON root must be an object")
    return parsed


@dataclass(frozen=True)
class VehicleTelemetry:
    schema_version: str
    event_id: str
    event_type: str
    event_time: str
    event_ts: float
    vehicle_id: str
    site_id: str
    id_tag: str
    seq: int
    soc_pct: float
    battery_temp_c: float
    requested_kw: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "event_id": self.event_id,
            "event_type": self.event_type,
            "event_time": self.event_time,
            "vehicle_id": self.vehicle_id,
            "site_id": self.site_id,
            "id_tag": self.id_tag,
            "seq": self.seq,
            "soc_pct": self.soc_pct,
            "battery_temp_c": self.battery_temp_c,
            "requested_kw": self.requested_kw,
        }


@dataclass(frozen=True)
class EvseTelemetry:
    schema_version: str
    event_id: str
    event_type: str
    event_time: str
    event_ts: float
    connector_id: str
    site_id: str
    id_tag: str
    transaction_id: str
    seq: int
    status: str
    offered_kw: float
    delivered_kw: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "event_id": self.event_id,
            "event_type": self.event_type,
            "event_time": self.event_time,
            "connector_id": self.connector_id,
            "site_id": self.site_id,
            "id_tag": self.id_tag,
            "transaction_id": self.transaction_id,
            "seq": self.seq,
            "status": self.status,
            "offered_kw": self.offered_kw,
            "delivered_kw": self.delivered_kw,
        }


@dataclass(frozen=True)
class CorrelatedEvent:
    schema_version: str
    session_id: str
    vehicle_id: str
    connector_id: str
    transaction_id: str
    site_id: str
    soc_pct: float
    battery_temp_c: float
    requested_kw: float
    offered_kw: float
    delivered_kw: float
    vehicle_event_id: str
    evse_event_id: str
    vehicle_event_time: str
    evse_event_time: str
    correlated_at: str
    evse_status: str = "Charging"
    # Sentinel: True when this is an EVSE-only "no vehicle" marker record
    no_vehicle_marker: bool = False

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class AssuranceEvent:
    event_id: str
    session_id: str
    attempt_id: int
    revision: int
    site_id: str
    vehicle_id: str
    connector_id: str
    diagnosis: str
    confidence: str
    offered_kw: float
    requested_kw: float
    delivered_kw: float
    recommended_action: str
    evidence_status: str
    baseline_would_dispatch: bool
    event_time: str
    emitted_at: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class DlqRecord:
    original_payload: Any
    source_topic: str
    error_type: str
    error_message: str
    processed_at: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def make_dlq_record(
    *,
    original_payload: Any,
    source_topic: str,
    error_type: DlqErrorType | str,
    error_message: str,
    now: float,
) -> DlqRecord:
    etype = error_type.value if isinstance(error_type, DlqErrorType) else str(error_type)
    return DlqRecord(
        original_payload=original_payload,
        source_topic=source_topic,
        error_type=etype,
        error_message=error_message,
        processed_at=format_iso_utc(now),
    )


def parse_vehicle_event(data: dict[str, Any]) -> VehicleTelemetry:
    ver = _check_schema_version(data)
    event_id = _require_str(data, "event_id")
    event_type = _require_str(data, "event_type")
    if event_type != "VEHICLE_TELEMETRY":
        raise EventValidationError(
            DlqErrorType.INVALID_VALUE,
            f"Expected event_type='VEHICLE_TELEMETRY', got {event_type!r}",
        )
    event_time = _require_str(data, "event_time")
    event_ts = parse_iso_utc(event_time, "event_time")
    vehicle_id = _require_str(data, "vehicle_id")
    site_id = _require_str(data, "site_id")
    id_tag = _require_str(data, "id_tag")
    seq = _require_int(data, "seq")
    if seq < 0:
        raise EventValidationError(DlqErrorType.MISSING_FIELD, "Field seq must be >= 0")
    soc_pct = _require_float(data, "soc_pct")
    if soc_pct < 0.0 or soc_pct > 100.0:
        raise EventValidationError(DlqErrorType.INVALID_VALUE, f"soc_pct must be in [0, 100], got {soc_pct}")
    battery_temp_c = _require_float(data, "battery_temp_c")
    requested_kw = _require_non_neg_float(data, "requested_kw", power=True)

    return VehicleTelemetry(
        schema_version=ver,
        event_id=event_id,
        event_type=event_type,
        event_time=event_time,
        event_ts=event_ts,
        vehicle_id=vehicle_id,
        site_id=site_id,
        id_tag=id_tag,
        seq=seq,
        soc_pct=soc_pct,
        battery_temp_c=battery_temp_c,
        requested_kw=requested_kw,
    )


def parse_evse_event(data: dict[str, Any]) -> EvseTelemetry:
    ver = _check_schema_version(data)
    event_id = _require_str(data, "event_id")
    event_type = _require_str(data, "event_type")
    if event_type != "EVSE_TELEMETRY":
        raise EventValidationError(
            DlqErrorType.INVALID_VALUE,
            f"Expected event_type='EVSE_TELEMETRY', got {event_type!r}",
        )
    event_time = _require_str(data, "event_time")
    event_ts = parse_iso_utc(event_time, "event_time")
    connector_id = _require_str(data, "connector_id")
    site_id = _require_str(data, "site_id")
    id_tag = _require_str(data, "id_tag")
    transaction_id = _require_str(data, "transaction_id")
    seq = _require_int(data, "seq")
    if seq < 0:
        raise EventValidationError(DlqErrorType.MISSING_FIELD, "Field seq must be >= 0")
    status = _require_str(data, "status")
    offered_kw = _require_non_neg_float(data, "offered_kw", power=True)
    delivered_kw = _require_non_neg_float(data, "delivered_kw", power=True)

    return EvseTelemetry(
        schema_version=ver,
        event_id=event_id,
        event_type=event_type,
        event_time=event_time,
        event_ts=event_ts,
        connector_id=connector_id,
        site_id=site_id,
        id_tag=id_tag,
        transaction_id=transaction_id,
        seq=seq,
        status=status,
        offered_kw=offered_kw,
        delivered_kw=delivered_kw,
    )


def parse_correlated_event(data: dict[str, Any]) -> CorrelatedEvent:
    ver = _check_schema_version(data)
    session_id = _require_str(data, "session_id")
    vehicle_id = _require_str(data, "vehicle_id")
    connector_id = _require_str(data, "connector_id")
    transaction_id = _require_str(data, "transaction_id")
    site_id = _require_str(data, "site_id")
    soc_pct = _require_float(data, "soc_pct")
    battery_temp_c = _require_float(data, "battery_temp_c")
    requested_kw = _require_non_neg_float(data, "requested_kw", power=True)
    offered_kw = _require_non_neg_float(data, "offered_kw", power=True)
    delivered_kw = _require_non_neg_float(data, "delivered_kw", power=True)
    no_vehicle_marker = bool(data.get("no_vehicle_marker", False))
    if no_vehicle_marker:
        raw_vid = data.get("vehicle_event_id", "")
        vehicle_event_id = raw_vid.strip() if isinstance(raw_vid, str) else ""
    else:
        vehicle_event_id = _require_str(data, "vehicle_event_id")
    evse_event_id = _require_str(data, "evse_event_id")
    vehicle_event_time = _require_str(data, "vehicle_event_time")
    evse_event_time = _require_str(data, "evse_event_time")
    parse_iso_utc(vehicle_event_time, "vehicle_event_time")
    parse_iso_utc(evse_event_time, "evse_event_time")
    correlated_at = _require_str(data, "correlated_at")
    parse_iso_utc(correlated_at, "correlated_at")
    evse_status = str(data.get("evse_status", "Charging"))

    return CorrelatedEvent(
        schema_version=ver,
        session_id=session_id,
        vehicle_id=vehicle_id,
        connector_id=connector_id,
        transaction_id=transaction_id,
        site_id=site_id,
        soc_pct=soc_pct,
        battery_temp_c=battery_temp_c,
        requested_kw=requested_kw,
        offered_kw=offered_kw,
        delivered_kw=delivered_kw,
        vehicle_event_id=vehicle_event_id,
        evse_event_id=evse_event_id,
        vehicle_event_time=vehicle_event_time,
        evse_event_time=evse_event_time,
        correlated_at=correlated_at,
        evse_status=evse_status,
        no_vehicle_marker=no_vehicle_marker,
    )
