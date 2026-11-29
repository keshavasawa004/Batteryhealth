"""Vehicle telemetry event builder for synthetic generator."""

from __future__ import annotations

from typing import Any

from core.schemas import SUPPORTED_SCHEMA_VERSION, format_iso_utc


def build_vehicle_event(
    *,
    event_id: str,
    event_ts: float,
    vehicle_id: str,
    site_id: str,
    id_tag: str,
    seq: int,
    soc_pct: float,
    battery_temp_c: float,
    requested_kw: float,
) -> dict[str, Any]:
    return {
        "schema_version": SUPPORTED_SCHEMA_VERSION,
        "event_id": event_id,
        "event_type": "VEHICLE_TELEMETRY",
        "event_time": format_iso_utc(event_ts),
        "vehicle_id": vehicle_id,
        "site_id": site_id,
        "id_tag": id_tag,
        "seq": seq,
        "soc_pct": round(soc_pct, 2),
        "battery_temp_c": round(battery_temp_c, 2),
        "requested_kw": round(requested_kw, 2),
    }
