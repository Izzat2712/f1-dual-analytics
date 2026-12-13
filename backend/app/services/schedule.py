from __future__ import annotations

from ..core import cache
from ..core.config import external_round_no, is_cancelled_round, local_round_no_from_external
from ..providers import jolpica
from ..providers.transport import request_scope


def to_session_iso8601(date_value: str | None, time_value: str | None) -> str | None:
    if not date_value:
        return None
    raw_time = str(time_value or "00:00:00Z").strip()
    if not raw_time:
        raw_time = "00:00:00Z"
    if raw_time.endswith("Z"):
        return f"{date_value}T{raw_time}"
    if "+" in raw_time or "-" in raw_time[1:]:
        return f"{date_value}T{raw_time}"
    return f"{date_value}T{raw_time}Z"


def extract_round_session_schedule(race: dict) -> list[dict]:
    has_sprint = bool(race.get("Sprint") or race.get("SprintQualifying"))
    if has_sprint:
        ordered_fields = [
            ("practice_1", "Practice 1", race.get("FirstPractice")),
            ("sprint_qualifying", "Sprint Qualifying", race.get("SprintQualifying")),
            ("sprint", "Sprint", race.get("Sprint")),
            ("qualifying", "Qualifying", race.get("Qualifying")),
            ("race", "Race", {"date": race.get("date"), "time": race.get("time")}),
        ]
    else:
        ordered_fields = [
            ("practice_1", "Practice 1", race.get("FirstPractice")),
            ("practice_2", "Practice 2", race.get("SecondPractice")),
            ("practice_3", "Practice 3", race.get("ThirdPractice")),
            ("qualifying", "Qualifying", race.get("Qualifying")),
            ("race", "Race", {"date": race.get("date"), "time": race.get("time")}),
        ]

    sessions: list[dict] = []
    for code, label, payload in ordered_fields:
        if not isinstance(payload, dict):
            continue
        start_utc = to_session_iso8601(payload.get("date"), payload.get("time"))
        if not start_utc:
            continue
        sessions.append(
            {
                "code": code,
                "label": label,
                "start_utc": start_utc,
            }
        )
    return sessions


def get_round_session_schedule(season: int, round_no: int) -> list[dict]:
    with request_scope(season) as revision:
        calendar = cache.SEASON_SESSION_SCHEDULE_CACHE.get((season, revision)) or []
        for entry in calendar:
            if entry["round"] == round_no and entry["session_schedule"]:
                return entry["session_schedule"]
        return cache.ROUND_SESSION_SCHEDULE_CACHE.load(
            (season, round_no, revision), lambda: _fetch_round_schedule(season, round_no),
            ttl_for=lambda rows: cache.available_ttl(rows, cache.ROUND_SESSION_SCHEDULE_CACHE.ttl),
        )


def _fetch_round_schedule(season, round_no):
    live_round = external_round_no(season, round_no)
    if live_round is None:
        return []

    try:
        payload = jolpica.fetch(f"{season}/{live_round}.json")
        races = payload.get("MRData", {}).get("RaceTable", {}).get("Races", [])
        race = races[0] if races else {}
        schedule = extract_round_session_schedule(race)
    except Exception:
        schedule = []

    return schedule


def get_season_session_schedule(season: int) -> list[dict]:
    with request_scope(season) as revision:
        return cache.SEASON_SESSION_SCHEDULE_CACHE.load(
            (season, revision), lambda: _fetch_season_schedule(season),
            ttl_for=lambda rows: cache.available_ttl(rows, cache.SEASON_SESSION_SCHEDULE_CACHE.ttl),
        )


def _fetch_season_schedule(season):
    try:
        payload = jolpica.fetch(f"{season}.json", limit=100)
        races = payload.get("MRData", {}).get("RaceTable", {}).get("Races", [])
        rounds: list[dict] = []
        for race in races:
            live_round = int(race.get("round", 0) or 0)
            local_round = local_round_no_from_external(season, live_round)
            if is_cancelled_round(season, local_round):
                continue
            schedule = extract_round_session_schedule(race)
            rounds.append(
                {
                    "round": local_round,
                    "race_name": race.get("raceName"),
                    "track": {
                        "name": race.get("Circuit", {}).get("circuitName"),
                        "country": race.get("Circuit", {}).get("Location", {}).get("country"),
                        "locality": race.get("Circuit", {}).get("Location", {}).get("locality"),
                    },
                    "session_schedule": schedule,
                }
            )
        rounds.sort(key=lambda item: item.get("round", 0))
    except Exception:
        rounds = []

    return rounds
