from __future__ import annotations

from fastapi import APIRouter, Query

from ..core.config import is_cancelled_round
from ..core.errors import validate_season
from ..season_data import SUPPORTED_SEASONS
from ..services.schedule import get_round_session_schedule, get_season_session_schedule
from ..services.season_comparisons import get_season_reliability, get_season_teammates
from ..services.seasons import get_round_payload, get_season_data

router = APIRouter()


@router.get("/api/casual/seasons")
def casual_seasons() -> dict:
    return {"seasons": SUPPORTED_SEASONS}


@router.get("/api/casual/teammates")
def casual_teammates(season: int = Query(2025)) -> dict:
    return get_season_teammates(season)


@router.get("/api/casual/reliability")
def casual_reliability(season: int = Query(2025)) -> dict:
    return get_season_reliability(season)


@router.get("/api/casual/overview")
def casual_overview(season: int = Query(2025)) -> dict:
    season_data = get_season_data(season)
    rounds = season_data.get("rounds", [])
    latest_round = rounds[-1] if rounds else None
    return {
        "season": season_data["season"],
        "driver_standings": season_data["driver_standings"],
        "constructor_standings": season_data["constructor_standings"],
        "power_unit_standings": season_data.get("power_unit_standings", []),
        "constructor_power_units": season_data.get("constructor_power_units", []),
        "points_progression": season_data["points_progression"],
        "progression_drivers": season_data["progression_drivers"],
        "constructor_points_progression": season_data["constructor_points_progression"],
        "progression_constructors": season_data["progression_constructors"],
        "power_unit_points_progression": season_data.get("power_unit_points_progression", []),
        "progression_power_units": season_data.get("progression_power_units", []),
        "rounds_count": len(rounds),
        "latest_round": latest_round["round"] if latest_round else None,
        "latest_track": latest_round["track"] if latest_round else None,
        "generated_from": season_data.get("generated_from"),
    }


@router.get("/api/casual/results/{round_no}")
def casual_results(round_no: int, season: int = Query(2025)) -> dict:
    payload = dict(get_round_payload(season, round_no))
    payload["sprint_starting_grid"] = payload.get("sprint_qualifying") or []
    payload["session_schedule"] = get_round_session_schedule(season, round_no)
    return payload


@router.get("/api/casual/rounds")
def casual_rounds(season: int = Query(2025)) -> dict:
    season_data = get_season_data(season)
    rounds_payload = {int(item["round"]): item for item in season_data.get("rounds", []) if item.get("round") is not None}
    rounds_summary = []
    for item in season_data.get("rounds_summary", []):
        summary = dict(item)
        summary_round = int(summary.get("round", 0) or 0)
        if is_cancelled_round(season_data["season"], summary_round):
            continue
        round_payload = rounds_payload.get(int(summary.get("round", 0) or 0), {})
        sprint_rows = round_payload.get("sprint") or []
        sprint_winner = None
        if sprint_rows:
            sprint_sorted = sorted(
                [row for row in sprint_rows if row.get("driver")],
                key=lambda row: int(row.get("position", 999) or 999),
            )
            if sprint_sorted:
                sprint_winner = sprint_sorted[0].get("driver")
        summary["sprint_winner"] = sprint_winner
        rounds_summary.append(summary)
    return {
        "season": season_data["season"],
        "rounds": rounds_summary,
        "count": len(rounds_summary),
    }


@router.get("/api/casual/session-schedule")
def casual_session_schedule(season: int = Query(SUPPORTED_SEASONS[-1])) -> dict:
    validate_season(season)
    rounds = get_season_session_schedule(season)
    return {"season": season, "rounds": rounds, "count": len(rounds)}
