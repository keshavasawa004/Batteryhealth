"""EVSE telemetry event builder for synthetic generator."""

from __future__ import annotations

from typing import Any

from core.schemas import SUPPORTED_SCHEMA_VERSION, format_iso_utc


def build_evse_event(
    *,
    event_id: str,
    event_ts: float,
    connector_id: str,
    site_id: str,
    id_tag: str,
    transaction_id: str,
    seq: int,
    status: str,
    offered_kw: float,
    delivered_kw: float,
) -> dict[str, Any]:
    return {
        "schema_version": SUPPORTED_SCHEMA_VERSION,
        "event_id": event_id,
        "event_type": "EVSE_TELEMETRY",
        "event_time": format_iso_utc(event_ts),
        "connector_id": connector_id,
        "site_id": site_id,
        "id_tag": id_tag,
        "transaction_id": transaction_id,
        "seq": seq,
        "status": status,
        "offered_kw": round(offered_kw, 2),
        "delivered_kw": round(delivered_kw, 2),
    }
