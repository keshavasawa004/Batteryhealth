"""Deterministic scenario generator for all FirstTry scenarios."""

from __future__ import annotations

import random
import uuid
from dataclasses import dataclass
from enum import Enum
from typing import Any

from generator.evse import build_evse_event
from generator.vehicle import build_vehicle_event


class ScenarioName(str, Enum):
    HEALTHY = "healthy"
    VEHICLE_LIMITED = "vehicle_limited"
    VEHICLE_LIMITED_LOW = "vehicle_limited_low"
    VEHICLE_LIMITED_TAPER = "vehicle_limited_taper"
    DELIVERY_LOSS = "delivery_loss"
    DELIVERY_LOSS_PARTIAL = "delivery_loss_partial"
    SUPPLY_LIMITED = "supply_limited"
    STALE_VEHICLE = "stale_vehicle"
    STALE_EVSE = "stale_evse"
    DUPLICATES = "duplicates"
    OUT_OF_ORDER = "out_of_order"
    CONFLICTING = "conflicting"
    MIXED = "mixed"


@dataclass(frozen=True)
class GeneratedTick:
    tick_time: float
    vehicle_events: list[tuple[str, dict[str, Any]]]  # (key=vehicle_id, payload)
    evse_events: list[tuple[str, dict[str, Any]]]     # (key=connector_id, payload)


@dataclass(frozen=True)
class SessionSpec:
    site_id: str
    vehicle_id: str
    connector_id: str
    id_tag: str
    transaction_id: str
    scenario: ScenarioName
    run_id: str = ""
    expected_diagnosis: str = "HEALTHY"
    expected_dispatch: bool = False
    expected_stale: bool = False
    fault_start_ts: float | None = None


def _expected_labels(sc: ScenarioName) -> tuple[str, bool, bool]:
    """Return (expected_diagnosis, expected_dispatch, expected_stale) for a scenario."""
    if sc in (ScenarioName.VEHICLE_LIMITED, ScenarioName.VEHICLE_LIMITED_LOW, ScenarioName.VEHICLE_LIMITED_TAPER):
        return "VEHICLE_LIMITED", False, False
    if sc in (ScenarioName.DELIVERY_LOSS, ScenarioName.DELIVERY_LOSS_PARTIAL):
        return "DELIVERY_LOSS", True, False
    if sc == ScenarioName.SUPPLY_LIMITED:
        return "SUPPLY_LIMITED", False, False
    if sc in (ScenarioName.STALE_VEHICLE, ScenarioName.STALE_EVSE):
        return "UNKNOWN", False, True
    if sc == ScenarioName.CONFLICTING:
        return "UNKNOWN", False, False
    return "HEALTHY", False, False


def _power_profile(scenario: ScenarioName, rng: random.Random, step: int = 0) -> tuple[float, float, float]:
    """Return (offered_kw, requested_kw, delivered_kw) for a scenario."""
    jitter = rng.uniform(-0.5, 0.5)
    if scenario == ScenarioName.HEALTHY:
        return 120.0, 115.0 + jitter, 114.0 + jitter
    if scenario == ScenarioName.VEHICLE_LIMITED:
        return 120.0, 35.0, 34.0
    if scenario == ScenarioName.VEHICLE_LIMITED_LOW:
        return 120.0, 12.0, 11.0
    if scenario == ScenarioName.VEHICLE_LIMITED_TAPER:
        req = max(18.0, 60.0 - step * 3.0)
        return 120.0, req, max(0.0, req - 1.0)
    if scenario == ScenarioName.DELIVERY_LOSS:
        return 120.0, 100.0, 20.0
    if scenario == ScenarioName.DELIVERY_LOSS_PARTIAL:
        return 120.0, 100.0, 60.0
    if scenario == ScenarioName.SUPPLY_LIMITED:
        return 60.0, 100.0, 58.0
    if scenario == ScenarioName.CONFLICTING:
        return 120.0, 100.0, 118.0
    # Default healthy baseline for stale/duplicates/out_of_order before fault triggers
    return 120.0, 115.0, 114.0


def build_sessions(
    *,
    num_sessions: int = 1,
    scenario: ScenarioName | str = ScenarioName.HEALTHY,
    seed: int = 42,
    site_count: int = 2,
    tx_prefix: str = "tx",
) -> list[SessionSpec]:
    rng = random.Random(seed)
    sc = ScenarioName(scenario)
    mix_pool = [
        ScenarioName.HEALTHY,
        ScenarioName.VEHICLE_LIMITED,
        ScenarioName.VEHICLE_LIMITED_LOW,
        ScenarioName.DELIVERY_LOSS,
        ScenarioName.DELIVERY_LOSS_PARTIAL,
        ScenarioName.SUPPLY_LIMITED,
        ScenarioName.STALE_VEHICLE,
        ScenarioName.DUPLICATES,
        ScenarioName.OUT_OF_ORDER,
        ScenarioName.CONFLICTING,
    ]
    run_id = uuid.uuid4().hex[:8]
    specs: list[SessionSpec] = []
    for i in range(num_sessions):
        site_id = f"site-{(i % site_count) + 1:02d}"
        assigned = rng.choice(mix_pool) if sc == ScenarioName.MIXED else sc
        exp_diag, exp_disp, exp_stale = _expected_labels(assigned)
        specs.append(
            SessionSpec(
                site_id=site_id,
                vehicle_id=f"veh-{i + 1:04d}",
                connector_id=f"conn-{i + 1:04d}",
                id_tag=f"tag-{i + 1:04d}",
                transaction_id=f"{tx_prefix}-{i + 1:04d}",
                scenario=assigned,
                run_id=run_id,
                expected_diagnosis=exp_diag,
                expected_dispatch=exp_disp,
                expected_stale=exp_stale,
            )
        )
    return specs


def generate_timeline(
    *,
    sessions: list[SessionSpec],
    start_ts: float,
    duration_s: float = 15.0,
    interval_s: float = 1.0,
    seed: int = 42,
    clock_skew_s: float = 0.0,
) -> list[GeneratedTick]:
    """Generate a deterministic sequence of vehicle and EVSE events across `duration_s`."""
    rng = random.Random(seed)
    steps = int(duration_s / interval_s) + 1
    timeline: list[GeneratedTick] = []
    stale_cutoff_s = min(4.0, duration_s / 3.0)

    fallback_rid = uuid.uuid4().hex[:8]
    for step in range(steps):
        t = start_ts + step * interval_s
        elapsed = step * interval_s
        v_list: list[tuple[str, dict[str, Any]]] = []
        e_list: list[tuple[str, dict[str, Any]]] = []
        is_final_step = step == steps - 1

        for idx, spec in enumerate(sessions):
            rid = spec.run_id or fallback_rid
            offered, requested, delivered = _power_profile(spec.scenario, rng, step=step)
            seq = step + 1
            skew = clock_skew_s if (idx % 2 == 0) else -clock_skew_s
            evse_skew = -0.5 * skew
            v_jitter = rng.uniform(-0.15, 0.15) if clock_skew_s else 0.0
            e_jitter = rng.uniform(-0.15, 0.15) if clock_skew_s else 0.0

            emit_vehicle = True
            emit_evse = True
            if spec.scenario == ScenarioName.STALE_VEHICLE and elapsed >= stale_cutoff_s:
                emit_vehicle = False
            if spec.scenario == ScenarioName.STALE_EVSE and elapsed >= stale_cutoff_s:
                emit_evse = False

            if emit_vehicle:
                v_ev = build_vehicle_event(
                    event_id=f"v-{spec.vehicle_id}-{spec.transaction_id}-{rid}-{seq}",
                    event_ts=t + skew + v_jitter,
                    vehicle_id=spec.vehicle_id,
                    site_id=spec.site_id,
                    id_tag=spec.id_tag,
                    seq=seq,
                    soc_pct=min(99.0, 45.0 + step * 0.5),
                    battery_temp_c=31.0 + rng.uniform(-0.3, 0.3),
                    requested_kw=requested,
                )
                v_list.append((spec.vehicle_id, v_ev))
                if spec.scenario == ScenarioName.DUPLICATES and step in (2, 5):
                    v_list.append((spec.vehicle_id, dict(v_ev)))
                if spec.scenario == ScenarioName.OUT_OF_ORDER and step == 4:
                    stale_seq_ev = build_vehicle_event(
                        event_id=f"v-{spec.vehicle_id}-{spec.transaction_id}-{rid}-ooo-{seq}",
                        event_ts=t - 2.0,
                        vehicle_id=spec.vehicle_id,
                        site_id=spec.site_id,
                        id_tag=spec.id_tag,
                        seq=max(1, seq - 2),
                        soc_pct=45.0,
                        battery_temp_c=30.0,
                        requested_kw=10.0,
                    )
                    v_list.append((spec.vehicle_id, stale_seq_ev))

            if emit_evse:
                is_terminal = is_final_step and spec.scenario not in (
                    ScenarioName.STALE_VEHICLE,
                    ScenarioName.STALE_EVSE,
                )
                evse_status = "Available" if is_terminal else "Charging"
                evse_offered = 0.0 if is_terminal else offered
                evse_delivered = 0.0 if is_terminal else delivered
                e_ev = build_evse_event(
                    event_id=f"e-{spec.connector_id}-{spec.transaction_id}-{rid}-{seq}",
                    event_ts=t + evse_skew + e_jitter,
                    connector_id=spec.connector_id,
                    site_id=spec.site_id,
                    id_tag=spec.id_tag,
                    transaction_id=spec.transaction_id,
                    seq=seq,
                    status=evse_status,
                    offered_kw=evse_offered,
                    delivered_kw=evse_delivered,
                )
                e_list.append((spec.connector_id, e_ev))
                if spec.scenario == ScenarioName.DUPLICATES and step in (2, 5):
                    e_list.append((spec.connector_id, dict(e_ev)))

        timeline.append(GeneratedTick(tick_time=t, vehicle_events=v_list, evse_events=e_list))

    return timeline
