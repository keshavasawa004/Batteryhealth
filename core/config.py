"""Environment-driven configuration for FirstTry (pure Python, no Kafka imports)."""

from __future__ import annotations

import os
from dataclasses import dataclass


def _env_float(name: str, default: float) -> float:
    raw = os.environ.get(name)
    return float(raw) if raw not in (None, "") else default


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    return int(raw) if raw not in (None, "") else default


def _env_str(name: str, default: str) -> str:
    raw = os.environ.get(name)
    return raw if raw not in (None, "") else default


@dataclass(frozen=True)
class Config:
    # Topics
    topic_vehicle_raw: str = "team-rocket_firsttry_vehicle_raw"
    topic_evse_raw: str = "team-rocket_firsttry_evse_raw"
    topic_correlated: str = "team-rocket_firsttry_correlated"
    topic_assurance: str = "team-rocket_assurance-events"
    topic_kpis: str = "team-rocket_firsttry_kpis"
    topic_dlq: str = "team-rocket_firsttry_dlq"

    # Consumer group prefix
    group_prefix: str = "team-rocket_firsttry"

    # Correlation engine
    correlation_window_s: float = 10.0
    late_tolerance_s: float = 30.0
    max_candidates_per_tag: int = 200
    state_ttl_s: float = 3600.0
    dedupe_max_size: int = 50_000
    dedupe_ttl_s: float = 1800.0

    # Diagnosis engine
    freshness_s: float = 5.0
    persistence_s: float = 5.0
    min_tol_kw: float = 5.0
    rel_tol: float = 0.10

    # Baseline NOC rule
    baseline_x_kw: float = 50.0
    baseline_y_s: float = 5.0

    # KPI aggregation
    kpi_window_s: float = 60.0
    kpi_grace_s: float = 15.0

    # Downstream
    ticket_webhook_url: str = "http://localhost:8001/tickets"
    generator_control_url: str = "http://localhost:8002"

    @classmethod
    def from_env(cls) -> "Config":
        return cls(
            topic_vehicle_raw=_env_str("TOPIC_VEHICLE_RAW", cls.topic_vehicle_raw),
            topic_evse_raw=_env_str("TOPIC_EVSE_RAW", cls.topic_evse_raw),
            topic_correlated=_env_str("TOPIC_CORRELATED", cls.topic_correlated),
            topic_assurance=_env_str("TOPIC_ASSURANCE", cls.topic_assurance),
            topic_kpis=_env_str("TOPIC_KPIS", cls.topic_kpis),
            topic_dlq=_env_str("TOPIC_DLQ", cls.topic_dlq),
            group_prefix=_env_str("KAFKA_GROUP_PREFIX", cls.group_prefix),
            correlation_window_s=_env_float("CORRELATION_WINDOW_S", cls.correlation_window_s),
            late_tolerance_s=_env_float("LATE_TOLERANCE_S", cls.late_tolerance_s),
            max_candidates_per_tag=_env_int("MAX_CANDIDATES_PER_TAG", cls.max_candidates_per_tag),
            state_ttl_s=_env_float("STATE_TTL_S", cls.state_ttl_s),
            dedupe_max_size=_env_int("DEDUPE_MAX_SIZE", cls.dedupe_max_size),
            dedupe_ttl_s=_env_float("DEDUPE_TTL_S", cls.dedupe_ttl_s),
            freshness_s=_env_float("FRESHNESS_S", cls.freshness_s),
            persistence_s=_env_float("PERSISTENCE_S", cls.persistence_s),
            min_tol_kw=_env_float("MIN_TOL_KW", cls.min_tol_kw),
            rel_tol=_env_float("REL_TOL", cls.rel_tol),
            baseline_x_kw=_env_float("BASELINE_X_KW", cls.baseline_x_kw),
            baseline_y_s=_env_float("BASELINE_Y_S", cls.baseline_y_s),
            kpi_window_s=_env_float("KPI_WINDOW_S", cls.kpi_window_s),
            kpi_grace_s=_env_float("KPI_GRACE_S", cls.kpi_grace_s),
            ticket_webhook_url=_env_str("TICKET_WEBHOOK_URL", cls.ticket_webhook_url),
            generator_control_url=_env_str("GENERATOR_CONTROL_URL", cls.generator_control_url),
        )
