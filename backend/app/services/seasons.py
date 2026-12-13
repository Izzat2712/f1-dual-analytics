from __future__ import annotations

import logging

from fastapi import HTTPException

from ..analytics.drivers import map_live_driver
from ..core import cache
from ..core.config import LIVE_RESULT_ROUND_OVERRIDES
from ..core.errors import validate_season
from ..providers import jolpica
from ..providers.transport import request_scope
from ..season_data import (
    normalize_constructor_name,
    power_unit_for_team,
    read_season_snapshot,
)


def result_time_value(row: dict) -> str:
    time_payload = row.get("Time", {}) if isinstance(row.get("Time"), dict) else {}
    return time_payload.get("time") or f"+{time_payload.get('millis', '-')}"


def map_result_row(season: int, row: dict) -> dict:
    return {
        "position": int(row.get("position", 0) or 0),
        "driver": map_live_driver(season, row.get("Driver", {})),
        "team": normalize_constructor_name(season, row.get("Constructor", {}).get("name")),
        "time": result_time_value(row),
        "points": float(row.get("points", 0) or 0),
        "grid": int(row.get("grid", 0) or 0),
        "status": row.get("status", ""),
    }


def map_qualifying_row(season: int, row: dict) -> dict:
    return {
        "position": int(row.get("position", 0) or 0),
        "driver": map_live_driver(season, row.get("Driver", {})),
        "q1": row.get("Q1") or None,
        "q2": row.get("Q2") or None,
        "q3": row.get("Q3") or None,
    }


def map_sprint_row(season: int, row: dict) -> dict:
    return {
        "position": int(row.get("position", 0) or 0),
        "driver": map_live_driver(season, row.get("Driver", {})),
        "team": normalize_constructor_name(season, row.get("Constructor", {}).get("name")),
        "points": float(row.get("points", 0) or 0),
        "time": row.get("Time", {}).get("time") if isinstance(row.get("Time"), dict) else None,
    }


def map_sprint_qualifying_rows(season: int, sprint_rows: list[dict]) -> list[dict]:
    rows = []
    for row in sprint_rows:
        rows.append(
            {
                "position": int(row.get("grid", 0) or 0),
                "driver": map_live_driver(season, row.get("Driver", {})),
                "team": normalize_constructor_name(season, row.get("Constructor", {}).get("name")),
                "sq1": None,
                "sq2": None,
                "sq3": None,
            }
        )
    return sorted(rows, key=lambda item: item["position"] or 999)


def build_live_summary(season: int, local_round_no: int, race_payload: dict, quali_payload: dict | None, sprint_payload: dict | None) -> dict:
    race_results = race_payload.get("Results", []) or []
    quali_results = (quali_payload or {}).get("QualifyingResults", []) or []
    sprint_results = (sprint_payload or {}).get("SprintResults", []) or []
    race_winner = race_results[0] if race_results else {}
    fastest_lap = next((item for item in race_results if item.get("FastestLap", {}).get("rank") == "1"), None)
    return {
        "round": local_round_no,
        "race_name": race_payload.get("raceName"),
        "date": race_payload.get("date"),
        "circuit": race_payload.get("Circuit", {}).get("circuitName"),
        "country": race_payload.get("Circuit", {}).get("Location", {}).get("country"),
        "winner": map_live_driver(season, race_winner.get("Driver", {})) if race_winner else None,
        "winner_team": normalize_constructor_name(season, race_winner.get("Constructor", {}).get("name")) if race_winner else None,
        "pole": map_live_driver(season, quali_results[0]["Driver"]) if quali_results else None,
        "pole_time": quali_results[0].get("Q3") if quali_results else None,
        "fastest_lap_driver": map_live_driver(season, fastest_lap.get("Driver", {})) if fastest_lap else None,
        "fastest_lap_time": (fastest_lap or {}).get("FastestLap", {}).get("Time", {}).get("time"),
        "had_sprint": len(sprint_results) > 0,
    }


def recompute_standings_from_rounds(data: dict) -> None:
    driver_rows = {row.get("driver"): dict(row) for row in data.get("driver_standings", []) if row.get("driver")}
    constructor_rows = {row.get("team"): dict(row) for row in data.get("constructor_standings", []) if row.get("team")}
    driver_points = {driver: 0.0 for driver in driver_rows}
    constructor_points = {team: 0.0 for team in constructor_rows}
    driver_wins = {driver: 0 for driver in driver_rows}
    constructor_wins = {team: 0 for team in constructor_rows}
    driver_podiums = {driver: 0 for driver in driver_rows}
    constructor_podiums = {team: 0 for team in constructor_rows}
    points_progression: list[dict] = []
    constructor_progression: list[dict] = []

    for round_payload in sorted(data.get("rounds", []), key=lambda item: int(item.get("round", 0) or 0)):
        results = round_payload.get("results") or []
        sprint = round_payload.get("sprint") or []
        if not results and not sprint:
            continue
        for section in (sprint, results):
            for row in section:
                driver = row.get("driver")
                team = row.get("team")
                points = float(row.get("points", 0) or 0)
                if driver:
                    driver_points[driver] = round(driver_points.get(driver, 0.0) + points, 1)
                    driver_rows.setdefault(driver, {"driver": driver, "team": team, "wins": 0, "podiums": 0})
                if team:
                    constructor_points[team] = round(constructor_points.get(team, 0.0) + points, 1)
                    constructor_rows.setdefault(team, {"team": team, "wins": 0, "podiums": 0})
        for row in results:
            driver = row.get("driver")
            team = row.get("team")
            try:
                position = int(row.get("position", 0) or 0)
            except (TypeError, ValueError):
                continue
            if position == 1:
                driver_wins[driver] = driver_wins.get(driver, 0) + 1
                constructor_wins[team] = constructor_wins.get(team, 0) + 1
            if 1 <= position <= 3:
                driver_podiums[driver] = driver_podiums.get(driver, 0) + 1
                constructor_podiums[team] = constructor_podiums.get(team, 0) + 1

        progression_row = {"round": int(round_payload.get("round", 0) or 0)}
        for driver in data.get("progression_drivers", []):
            progression_row[driver] = round(driver_points.get(driver, 0.0), 1)
        points_progression.append(progression_row)

        constructor_row = {"round": int(round_payload.get("round", 0) or 0)}
        for team in data.get("progression_constructors", []):
            constructor_row[team] = round(constructor_points.get(team, 0.0), 1)
        constructor_progression.append(constructor_row)

    data["driver_standings"] = [
        {
            "position": idx,
            "driver": driver,
            "points": round(driver_points.get(driver, 0.0), 1),
            "wins": driver_wins.get(driver, 0),
            "podiums": driver_podiums.get(driver, 0),
            "team": driver_rows.get(driver, {}).get("team"),
        }
        for idx, driver in enumerate(
            sorted(driver_rows, key=lambda name: (-driver_points.get(name, 0.0), -driver_wins.get(name, 0), name)),
            start=1,
        )
    ]
    data["constructor_standings"] = [
        {
            "position": idx,
            "team": team,
            "points": round(constructor_points.get(team, 0.0), 1),
            "wins": constructor_wins.get(team, 0),
            "podiums": constructor_podiums.get(team, 0),
        }
        for idx, team in enumerate(
            sorted(constructor_rows, key=lambda name: (-constructor_points.get(name, 0.0), -constructor_wins.get(name, 0), name)),
            start=1,
        )
    ]
    data["points_progression"] = points_progression
    data["constructor_points_progression"] = constructor_progression

    power_unit_totals: dict[str, float] = {}
    constructor_power_units = []
    for row in data["constructor_standings"]:
        team = row.get("team")
        power_unit = power_unit_for_team(int(data.get("season", 0) or 0), team)
        if not team or not power_unit:
            continue
        constructor_power_units.append({"team": team, "power_unit": power_unit})
        power_unit_totals[power_unit] = round(power_unit_totals.get(power_unit, 0.0) + float(row.get("points", 0) or 0), 1)

    progression_power_units = sorted(power_unit_totals, key=lambda item: (-power_unit_totals[item], item))
    power_unit_progression = []
    for row in constructor_progression:
        power_unit_row = {"round": row["round"]}
        for team in data.get("progression_constructors", []):
            power_unit = power_unit_for_team(int(data.get("season", 0) or 0), team)
            if not power_unit:
                continue
            power_unit_row[power_unit] = round(power_unit_row.get(power_unit, 0.0) + float(row.get(team, 0) or 0), 1)
        for power_unit in progression_power_units:
            power_unit_row.setdefault(power_unit, 0.0)
        power_unit_progression.append(power_unit_row)

    data["constructor_power_units"] = constructor_power_units
    data["progression_power_units"] = progression_power_units
    data["power_unit_points_progression"] = power_unit_progression
    data["power_unit_standings"] = [
        {
            "position": idx,
            "power_unit": power_unit,
            "points": round(power_unit_totals.get(power_unit, 0.0), 1),
            "teams": [item["team"] for item in constructor_power_units if item["power_unit"] == power_unit],
        }
        for idx, power_unit in enumerate(progression_power_units, start=1)
    ]


def apply_live_round_overlay(data: dict) -> bool:
    season = int(data.get("season", 0) or 0)
    if season != 2026:
        return True

    complete = True
    rounds_by_no = {int(item.get("round", 0) or 0): item for item in data.get("rounds", [])}
    for (override_season, local_round_no), _live_round_no in LIVE_RESULT_ROUND_OVERRIDES.items():
        if override_season != season:
            continue
        round_payload = rounds_by_no.get(local_round_no)
        if not round_payload:
            continue
        try:
            race_payload = jolpica.fetch_live_race(season, local_round_no, "results")
            if not race_payload or not race_payload.get("Results"):
                complete = False
                continue
            if race_payload.get("raceName") != round_payload.get("race"):
                continue
            quali_payload = jolpica.fetch_live_race(season, local_round_no, "qualifying")
            sprint_payload = jolpica.fetch_live_race(season, local_round_no, "sprint")
        except Exception:
            complete = False
            continue

        location = race_payload.get("Circuit", {}).get("Location", {})
        round_payload["date"] = race_payload.get("date")
        round_payload["track"] = {
            "name": race_payload.get("Circuit", {}).get("circuitName"),
            "country": location.get("country"),
            "locality": location.get("locality"),
        }
        round_payload["results"] = [map_result_row(season, row) for row in race_payload.get("Results", [])]
        round_payload["qualifying"] = [map_qualifying_row(season, row) for row in (quali_payload or {}).get("QualifyingResults", [])]
        sprint_rows = (sprint_payload or {}).get("SprintResults", [])
        round_payload["sprint"] = [map_sprint_row(season, row) for row in sprint_rows]
        round_payload["sprint_qualifying"] = map_sprint_qualifying_rows(season, sprint_rows)
        round_payload["summary"] = build_live_summary(season, local_round_no, race_payload, quali_payload, sprint_payload)

    data["rounds_summary"] = [round_payload.get("summary") for round_payload in data.get("rounds", []) if round_payload.get("summary")]
    recompute_standings_from_rounds(data)
    return complete


logger = logging.getLogger(__name__)


def get_season_data(season: int) -> dict:
    validate_season(season)

    def load():
        try:
            data = read_season_snapshot(season)
            return data, apply_live_round_overlay(data)
        except (OSError, ValueError, RuntimeError, KeyError, TypeError) as exc:
            logger.error("Season %s snapshot load failed (%s)", season, type(exc).__name__)
            return None, False

    with request_scope(season) as revision:
        data, _ = cache.SEASON_CACHE.load(
            (season, revision), load,
            ttl_for=lambda result: cache.SEASON_CACHE.ttl if result[1] else cache.NEGATIVE_TTL,
        )
    if data is None:
        raise HTTPException(status_code=500, detail=f"Failed to load season {season}.")
    return data


def get_round_payload(season: int, round_no: int) -> dict:
    season_data = get_season_data(season)
    for item in season_data.get("rounds", []):
        if item["round"] == round_no:
            return item
    raise HTTPException(status_code=404, detail=f"Round {round_no} not found for season {season_data['season']}")


def get_driver_result(season: int, round_no: int, driver: str) -> dict:
    round_payload = get_round_payload(season, round_no)
    for result in round_payload.get("results", []):
        if result["driver"] == driver:
            return result
    raise HTTPException(status_code=404, detail=f"Driver '{driver}' not found in round {round_no}")
