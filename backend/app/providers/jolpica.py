from __future__ import annotations

import os
from urllib.parse import urlencode
from urllib.request import urlopen

from ..analytics.timing import parse_lap_time_to_seconds
from ..analytics.pit_stops import normalize_jolpica_pits
from ..core import cache
from ..core.config import external_round_no
from ..season_data import BASE, JOLPICA_RATE_LIMIT, fetch as ingestion_fetch
from .transport import ProviderError, cached_request, read_json, request_deadline, revision_key


def fetch_live_race(season: int, local_round_no: int, endpoint: str) -> dict | None:
    live_round = external_round_no(season, local_round_no)
    if live_round is None:
        return None
    payload = fetch(f"{season}/{live_round}/{endpoint}.json")
    races = payload.get("MRData", {}).get("RaceTable", {}).get("Races", [])
    return races[0] if races else None


def load_lap_times_by_driver(
    season: int,
    round_no: int,
    driver_id_to_name: dict[str, str],
    *,
    keep_missing: bool = False,
) -> tuple[dict[str, dict[int, float | None]], int]:
    lap_times_by_driver: dict[str, dict[int, float | None]] = {}
    max_lap = 0
    live_round = external_round_no(season, round_no)
    if live_round is None:
        return lap_times_by_driver, max_lap

    first_page = fetch_positions_fast(f"{season}/{live_round}/laps.json", limit=100, offset=0)
    first_mr = first_page.get("MRData", {})
    try:
        total_rows = int(first_mr.get("total", 0))
        limit_rows = max(1, int(first_mr.get("limit", 100)))
    except (TypeError, ValueError):
        total_rows = 0
        limit_rows = 100

    all_pages = [first_page]
    for offset in range(limit_rows, total_rows, limit_rows):
        all_pages.append(fetch_positions_fast(f"{season}/{live_round}/laps.json", limit=limit_rows, offset=offset))

    for page in all_pages:
        page_races = page.get("MRData", {}).get("RaceTable", {}).get("Races", [])
        page_payload = page_races[0] if page_races else {}
        for lap in page_payload.get("Laps", []):
            try:
                lap_no = int(lap.get("number", 0))
            except (TypeError, ValueError):
                continue
            if lap_no <= 0:
                continue
            max_lap = max(max_lap, lap_no)
            for timing in lap.get("Timings", []):
                driver_name = driver_id_to_name.get(timing.get("driverId", ""))
                if not driver_name:
                    continue
                lap_seconds = parse_lap_time_to_seconds(timing.get("time"))
                if lap_seconds is None and not keep_missing:
                    continue
                bucket = lap_times_by_driver.setdefault(driver_name, {})
                bucket[lap_no] = lap_seconds

    return lap_times_by_driver, max_lap


def load_pit_laps_by_driver(
    season: int,
    round_no: int,
    driver_id_to_name: dict[str, str],
) -> dict[str, list[int]]:
    pit_laps_by_driver: dict[str, set[int]] = {}
    observations, _ = load_pit_observations(season, round_no)
    for stop in observations:
        driver_name = driver_id_to_name.get(stop["provider_driver"])
        if driver_name and stop["lap"] is not None:
            pit_laps_by_driver.setdefault(driver_name, set()).add(stop["lap"])
    return {driver: sorted(laps) for driver, laps in pit_laps_by_driver.items()}


def load_pit_observations(season, round_no):
    live_round = external_round_no(season, round_no)
    if live_round is None:
        return [], False
    store = cache.PIT_OBSERVATIONS_CACHE
    return store.load(
        (revision_key(), "jolpica", season, live_round),
        lambda: _fetch_pit_observations(season, live_round),
        ttl_for=lambda result: cache.available_ttl(result[0] and result[1], store.ttl),
    )


def _fetch_pit_observations(season, live_round):
    path = f"{season}/{live_round}/pitstops.json"
    try:
        first_page = fetch_positions_fast(path, limit=100, offset=0)
    except (ProviderError, OSError, ValueError):
        return [], False

    first_mr = first_page.get("MRData", {})
    try:
        total_rows = int(first_mr.get("total", 0))
        limit_rows = max(1, int(first_mr.get("limit", 100)))
    except (TypeError, ValueError):
        total_rows = 0
        limit_rows = 100

    all_pages = [first_page]
    complete = True
    for offset in range(limit_rows, total_rows, limit_rows):
        try:
            all_pages.append(fetch_positions_fast(path, limit=limit_rows, offset=offset))
        except (ProviderError, OSError, ValueError):
            complete = False
            break

    rows = []
    for page in all_pages:
        page_races = page.get("MRData", {}).get("RaceTable", {}).get("Races", [])
        for race in page_races:
            if str(race.get("season", season)) == str(season) and str(race.get("round", live_round)) == str(live_round):
                rows.extend(race.get("PitStops", []))
    return normalize_jolpica_pits(rows), complete and len(rows) >= total_rows


def load_official_results_rows(season: int, round_no: int, session_kind: str = "race") -> list[dict]:
    normalized_session = str(session_kind or "race").strip().lower()
    live_round = external_round_no(season, round_no)
    if live_round is None:
        return []
    endpoint = f"{season}/{live_round}/results.json"
    if normalized_session == "sprint":
        endpoint = f"{season}/{live_round}/sprint.json"
    try:
        payload = fetch_positions_fast(endpoint)
    except (ProviderError, OSError, ValueError):
        return []
    races = payload.get("MRData", {}).get("RaceTable", {}).get("Races", [])
    classification = "SprintResults" if normalized_session == "sprint" else "Results"
    return (races[0] if races else {}).get(classification, [])


def shorten_race_results_ttl(season, round_no):
    live_round = external_round_no(season, round_no)
    if live_round is not None:
        key = (revision_key(), (f"{season}/{live_round}/results.json", ""))
        cache.JOLPICA_CACHE.shorten_ttl(key, cache.NEGATIVE_TTL)


def fetch(path: str, **query: str | int) -> dict:
    qs = f"?{urlencode(sorted(query.items()))}" if query else ""
    url = f"{BASE}/{path}{qs}"
    deadline = request_deadline(5)

    def load():
        result = read_json(urlopen, url, limiter=JOLPICA_RATE_LIMIT, deadline=deadline, timeout=4, attempts=1)
        if not isinstance(result, dict) or not isinstance(result.get("MRData"), dict):
            raise ProviderError("invalid response")
        return result

    return cached_request(
        cache.JOLPICA_CACHE, (path, qs), load, provider="Jolpica", operation=path,
        deadline=deadline, has_rows=lambda result: _has_rows(path, result),
    )


def _has_rows(path, result):
    races = result["MRData"].get("RaceTable", {}).get("Races", [])
    field = {
        "laps.json": "Laps", "pitstops.json": "PitStops", "results.json": "Results",
        "qualifying.json": "QualifyingResults", "sprint.json": "SprintResults",
    }.get(path.rsplit("/", 1)[-1])
    return any(race.get(field) for race in races) if field else bool(races)


def fetch_positions_fast(path: str, **query: str | int) -> dict:
    if os.environ.get("UPDATE_GP_STRICT_TIMING") == "1":
        return ingestion_fetch(path, **query)
    return fetch(path, **query)
