"""Offline lap selection. Decisions correspond one-to-one with input rows in order."""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable
from math import isfinite
from typing import Literal, TypedDict, get_args

from ..core.identity import SessionKind

POLICY_VERSION = 1
Policy = Literal["recorded", "timing_only", "representative", "clean_stint", "qualifying"]
Conditions = Literal["wet", "dry"]
_INTERRUPTIONS = ("safety_car", "virtual_safety_car", "red_flag", "yellow_flag")
_QUALIFYING = ("qualifying", "sprint-qualifying", "sprint-shootout")


class LapObservation(TypedDict, total=False):
    """Normalized session row. Only lap_us is needed for basic recorded timing.

    Omitted or null flags are unknown. Green denotes evidence for the whole lap.
    reconstructed refers only to timing, independently of position_source.
    """

    driver_id: str
    session_id: str
    session_kind: SessionKind
    lap: int | None
    lap_us: int | None
    sectors_us: list[int | None]
    speeds_kmh: dict[str, float | None]
    start_us: int | None
    end_us: int | None
    start_utc: str | None
    end_utc: str | None
    pit_in_us: int | None
    pit_out_us: int | None
    pit_in: bool | None
    pit_out: bool | None
    track_status: list[str] | None
    conditions: Conditions | None
    stint: int | None
    compound: str | None
    tyre_age_laps: float | None
    accurate: bool | None
    deleted: bool | None
    generated: bool | None
    reconstructed: bool | None
    valid: bool | None
    timed_attempt: bool | None
    source: str
    quality_warnings: list[str]


def _pit(row, field):
    if type(row.get(field + "_us")) is int:
        return True
    flag = row.get(field)
    return flag if type(flag) is bool else None


def _evaluate(row: LapObservation, policy: Policy, conditions: Conditions | None):
    excluded, unknown = [], []
    strict = policy in ("representative", "clean_stint")
    qualifying = policy == "qualifying"
    pace = strict or policy == "timing_only"

    def missing(reason, required):
        unknown.append(reason)
        if required:
            excluded.append(reason)

    duration = row.get("lap_us")
    if duration is None:
        missing("missing_duration", True)
    elif type(duration) not in (int, float) or not isfinite(duration) or duration <= 0:
        excluded.append("invalid_duration")

    for field, bad, reason in (
        ("accurate", False, "inaccurate_lap"),
        ("deleted", True, "deleted_lap"),
        ("generated", True, "generated_lap"),
        ("reconstructed", True, "reconstructed_timing"),
    ):
        if row.get(field) is bad:
            excluded.append(reason)
        elif type(row.get(field)) is not bool:
            missing("unknown_" + field, strict or qualifying)
    if row.get("valid") is False:
        excluded.append("invalid_lap")

    kind, lap = row.get("session_kind"), row.get("lap")
    if kind not in get_args(SessionKind):
        missing("unknown_session_kind", strict or qualifying)
    elif qualifying and kind not in _QUALIFYING:
        excluded.append("unsupported_session")
    if pace and kind in ("race", "sprint") and lap == 1:
        excluded.append("opening_lap")
    if type(lap) is not int or lap <= 0:
        missing("unknown_lap_number", strict)

    pit_in, pit_out = _pit(row, "pit_in"), _pit(row, "pit_out")
    if pit_in is None or pit_out is None:
        missing("unknown_pit_coverage", strict or qualifying)
    if pace or qualifying:
        if pit_in is True:
            excluded.append("pit_in_lap")
        if pit_out is True:
            excluded.append("pit_out_lap")

    statuses = set(row.get("track_status") or [])
    if not statuses or statuses.difference(_INTERRUPTIONS, {"green"}):
        missing("unknown_track_status", strict)
    if pace or qualifying:
        excluded.extend(status for status in _INTERRUPTIONS if status in statuses)

    weather = row.get("conditions")
    if weather not in ("wet", "dry"):
        missing("unknown_conditions", strict)
    elif strict and conditions is not None and weather != conditions:
        excluded.append("incompatible_conditions")

    if policy == "clean_stint":
        stint = row.get("stint")
        if type(stint) is not int or stint <= 0:
            missing("missing_stint", True)
        compound = (row.get("compound") or "").strip().upper()
        if compound not in ("SOFT", "MEDIUM", "HARD", "INTERMEDIATE", "WET"):
            missing("unknown_compound", True)
        elif weather in ("wet", "dry") and (compound in ("INTERMEDIATE", "WET")) != (weather == "wet"):
            excluded.append("incompatible_tyres")
        age = row.get("tyre_age_laps")
        if type(age) not in (int, float) or not isfinite(age) or age < 0:
            missing("unknown_tyre_age", True)

    if qualifying:
        if row.get("timed_attempt") is None:
            missing("unknown_timed_attempt", True)
        elif row["timed_attempt"] is not True:
            excluded.append("not_timed_attempt")

    return {
        "included": not excluded,
        "reasons": excluded or ["eligible"],
        "uncertainties": unknown,
    }


def evaluate_laps(
    laps: Iterable[LapObservation], policy: Policy, *, conditions: Conditions | None = None,
) -> dict:
    """Evaluate one explicit policy. Optional wet/dry selection applies to strict pace."""
    if policy not in get_args(Policy):
        raise ValueError("Unknown lap policy")
    if conditions is not None and (
        conditions not in ("wet", "dry") or policy not in ("representative", "clean_stint")
    ):
        raise ValueError("Select wet or dry only for representative or clean_stint")

    decisions = []
    uncertainties = Counter()
    coverage = Counter()
    warnings = set()
    for row in laps:
        decision = _evaluate(row, policy, conditions)
        decisions.append(decision)
        uncertainties.update(decision["uncertainties"])
        warnings.update(row.get("quality_warnings", []))
        statuses = set(row.get("track_status") or [])
        if statuses == {"green"}:
            coverage["green"] += 1
        coverage.update(status for status in _INTERRUPTIONS if status in statuses)
        if row.get("conditions") in ("wet", "dry"):
            coverage[row["conditions"]] += 1
        if "unknown_pit_coverage" not in decision["uncertainties"]:
            coverage["pit_known"] += 1

    included = sum(d["included"] for d in decisions)
    status = "ok"
    if not included:
        # Missing evidence matters only when it could change a rejection.
        incomplete = any(set(d["reasons"]).issubset(d["uncertainties"]) for d in decisions)
        status = "insufficient_coverage" if incomplete or not decisions else "no_eligible_laps"
    return {
        "policy": policy, "policy_version": POLICY_VERSION, "conditions": conditions,
        "status": status, "decisions": decisions,
        "available": len(decisions), "included": included, "excluded": len(decisions) - included,
        "uncertainty_counts": dict(uncertainties), "coverage": dict(coverage),
        "quality_warnings": sorted(warnings.union(uncertainties)),
    }
