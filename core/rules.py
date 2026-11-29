"""Three-number EV charging diagnosis rules (pure Python, no Kafka imports)."""

from __future__ import annotations

import math
from dataclasses import dataclass
from enum import Enum


class Diagnosis(str, Enum):
    HEALTHY = "HEALTHY"
    VEHICLE_LIMITED = "VEHICLE_LIMITED"
    DELIVERY_LOSS = "DELIVERY_LOSS"
    SUPPLY_LIMITED = "SUPPLY_LIMITED"
    UNKNOWN = "UNKNOWN"


class Action(str, Enum):
    NONE = "NONE"
    NO_TECHNICIAN_DISPATCH = "NO_TECHNICIAN_DISPATCH"
    DISPATCH_TECHNICIAN = "DISPATCH_TECHNICIAN"
    INVESTIGATE_SUPPLY = "INVESTIGATE_SUPPLY"


@dataclass(frozen=True)
class RuleOutcome:
    diagnosis: Diagnosis
    recommended_action: Action
    evidence_status: str


def creates_ticket(diagnosis: str, confidence: str) -> bool:
    """Single source of truth for whether an assurance event triggers a technician/ops ticket."""
    return diagnosis == Diagnosis.DELIVERY_LOSS.value or (
        diagnosis == Diagnosis.SUPPLY_LIMITED.value and confidence == "HIGH"
    )


def tol(x: float, min_tol_kw: float = 5.0, rel_tol: float = 0.10) -> float:
    return max(min_tol_kw, rel_tol * x)


def evaluate_reading(
    *,
    offered_kw: float,
    requested_kw: float,
    delivered_kw: float,
    vehicle_age_s: float,
    evse_age_s: float,
    freshness_s: float = 5.0,
    min_tol_kw: float = 5.0,
    rel_tol: float = 0.10,
    evse_status: str = "Charging",
) -> RuleOutcome:
    """Evaluate a correlated reading according to TRD Section 8 evaluation order."""
    # 1. Stale check (processing-time age)
    veh_stale = vehicle_age_s > freshness_s
    evse_stale = evse_age_s > freshness_s
    if veh_stale and evse_stale:
        return RuleOutcome(Diagnosis.UNKNOWN, Action.NONE, "STALE_BOTH")
    if veh_stale:
        return RuleOutcome(Diagnosis.UNKNOWN, Action.NONE, "STALE_VEHICLE")
    if evse_stale:
        return RuleOutcome(Diagnosis.UNKNOWN, Action.NONE, "STALE_EVSE")

    # 2. Inconsistent / non-finite / negative values
    vals = (offered_kw, requested_kw, delivered_kw)
    if any((not math.isfinite(v) or v < 0.0) for v in vals):
        return RuleOutcome(Diagnosis.UNKNOWN, Action.NONE, "CONFLICTING")

    # 2b. Explicit EVSE Faulted status must be diagnosed as DELIVERY_LOSS, not SUPPLY_LIMITED
    if evse_status.strip().lower() == "faulted":
        return RuleOutcome(Diagnosis.DELIVERY_LOSS, Action.DISPATCH_TECHNICIAN, "EVSE_FAULT_STATUS")

    # Cap absolute tolerance at 25% of max(offered, requested) so small chargers (e.g. 11 kW)
    # don't have delivery shortfalls masked by a 5 kW floor.
    max_power = max(offered_kw, requested_kw)
    eff_min_tol = min(min_tol_kw, 0.25 * max_power)

    t_off = tol(offered_kw, eff_min_tol, rel_tol)
    t_req = tol(requested_kw, eff_min_tol, rel_tol)

    if delivered_kw > offered_kw + t_off or delivered_kw > requested_kw + t_req:
        return RuleOutcome(Diagnosis.UNKNOWN, Action.NONE, "CONFLICTING")

    # 3. SUPPLY_LIMITED
    if offered_kw < requested_kw - t_req and abs(delivered_kw - offered_kw) <= t_off:
        return RuleOutcome(Diagnosis.SUPPLY_LIMITED, Action.INVESTIGATE_SUPPLY, "FRESH")

    # 4. VEHICLE_LIMITED
    if requested_kw < offered_kw - t_off and abs(delivered_kw - requested_kw) <= t_req:
        return RuleOutcome(Diagnosis.VEHICLE_LIMITED, Action.NO_TECHNICIAN_DISPATCH, "FRESH")

    # 5. DELIVERY_LOSS
    ref = min(offered_kw, requested_kw)
    t_ref = tol(ref, eff_min_tol, rel_tol)
    if delivered_kw < ref - t_ref:
        return RuleOutcome(Diagnosis.DELIVERY_LOSS, Action.DISPATCH_TECHNICIAN, "FRESH")

    # 6. HEALTHY: mutually consistent
    if abs(offered_kw - requested_kw) <= max(t_off, t_req) and abs(delivered_kw - ref) <= t_ref:
        return RuleOutcome(Diagnosis.HEALTHY, Action.NONE, "FRESH")

    # 7. Anything else -> UNKNOWN
    return RuleOutcome(Diagnosis.UNKNOWN, Action.NONE, "AMBIGUOUS")
