from __future__ import annotations

from datetime import datetime, timedelta

from fastapi import HTTPException

from ..analytics.drivers import (
    driver_code_from_name,
    resolve_driver_selection,
    normalize_driver_label,
)
from ..analytics.telemetry import (
    downsample_rows,
    to_float_or_none,
    metric_stats,
    normalize_car_samples,
)
from ..analytics.timing import (
    build_normalized_lap_times_lookup,
    count_lap_time_matches,
    expected_lap_count,
    format_lap_time,
    parse_iso8601,
)
from ..core import cache
from ..providers import jolpica, openf1
from ..providers.transport import ProviderError, request_scope
from ..season_data import map_driver, normalize_constructor_name
from ..services.seasons import get_round_payload


def build_round_telemetry_catalog(season: int, round_no: int, session_kind: str = "race") -> dict:
    normalized_session = str(session_kind or "race").strip().lower()
    if normalized_session not in {"race", "sprint"}:
        normalized_session = "race"

    with request_scope(season) as revision:
        return cache.TELEMETRY_CATALOG_CACHE.load(
            (season, round_no, normalized_session, revision),
            lambda: _fetch_telemetry_catalog(season, round_no, normalized_session),
            ttl_for=lambda payload: cache.available_ttl(
                payload["drivers"] and all(driver["laps"] for driver in payload["drivers"]),
                cache.TELEMETRY_CATALOG_CACHE.ttl,
            ),
        )


def _fetch_telemetry_catalog(season, round_no, normalized_session):
    round_payload = get_round_payload(season, round_no)
    rows_source = round_payload.get("sprint") if normalized_session == "sprint" else round_payload.get("results")
    rows = sorted(rows_source or [], key=lambda row: int(row.get("position", 999) or 999))

    if not rows:
        raw_rows = jolpica.load_official_results_rows(season, round_no, normalized_session)
        for item in raw_rows:
            driver_info = item.get("Driver", {})
            driver_name = map_driver(driver_info) if driver_info else None
            if not driver_name:
                continue
            rows.append(
                {
                    "position": int(item.get("position", 999) or 999),
                    "driver": driver_name,
                    "team": normalize_constructor_name(season, item.get("Constructor", {}).get("name")),
                }
            )
        rows.sort(key=lambda row: int(row.get("position", 999) or 999))
    if not rows:
        try:
            rows = openf1.load_openf1_session_driver_rows(season, round_payload, normalized_session)
        except ProviderError:
            rows = []

    raw_results = jolpica.load_official_results_rows(season, round_no, normalized_session)
    lap_times_by_driver: dict[str, dict[int, float]] = {}
    max_lap_seen = 0
    source = "unavailable"
    row_driver_count = sum(1 for row in rows if row.get("driver"))
    if normalized_session == "race":
        driver_id_to_name: dict[str, str] = {}
        for row in raw_results:
            driver = row.get("Driver", {})
            driver_id = driver.get("driverId")
            driver_name = map_driver(driver) if driver else None
            if driver_id and driver_name:
                driver_id_to_name[driver_id] = driver_name
        if driver_id_to_name:
            try:
                lap_times_by_driver, max_lap_seen = jolpica.load_lap_times_by_driver(season, round_no, driver_id_to_name)
                if lap_times_by_driver:
                    source = "jolpica"
            except Exception:
                lap_times_by_driver, max_lap_seen = {}, 0

    current_match_count = count_lap_time_matches(rows, lap_times_by_driver) if lap_times_by_driver else 0
    should_try_openf1 = not lap_times_by_driver
    if normalized_session == "race" and row_driver_count and current_match_count < row_driver_count:
        should_try_openf1 = True

    if should_try_openf1:
        try:
            openf1_lap_times_by_driver, openf1_max_lap_seen = openf1.load_openf1_lap_times_by_driver(
                season,
                round_payload,
                normalized_session,
            )
            openf1_match_count = count_lap_time_matches(rows, openf1_lap_times_by_driver) if openf1_lap_times_by_driver else 0
            if openf1_lap_times_by_driver and (not lap_times_by_driver or openf1_match_count > current_match_count):
                lap_times_by_driver = openf1_lap_times_by_driver
                max_lap_seen = openf1_max_lap_seen
                source = "openf1"
        except Exception:
            if not lap_times_by_driver:
                lap_times_by_driver, max_lap_seen = {}, 0

    expected_total_laps = expected_lap_count(season, round_no, raw_results)
    fallback_laps = 24 if normalized_session == "sprint" else 57
    total_laps = max(1, expected_total_laps or max_lap_seen or fallback_laps)
    if not lap_times_by_driver:
        if rows:
            payload = {
                "season": season,
                "round": round_no,
                "race": round_payload.get("race"),
                "session": normalized_session,
                "source": "unavailable",
                "total_laps": total_laps,
                "drivers": [
                    {
                        "driver": row.get("driver"),
                        "team": row.get("team"),
                        "position": int(row.get("position", idx + 1) or (idx + 1)),
                        "laps": [],
                        "fastest_lap": None,
                    }
                    for idx, row in enumerate(rows)
                    if row.get("driver")
                ],
            }
            return payload
        payload = {
            "season": season,
            "round": round_no,
            "race": round_payload.get("race"),
            "session": normalized_session,
            "source": "unavailable",
            "total_laps": 0,
            "drivers": [],
        }
        return payload

    normalized_lap_times_by_driver = build_normalized_lap_times_lookup(lap_times_by_driver)
    drivers: list[dict] = []
    for row in rows:
        driver_name = row.get("driver")
        if not driver_name:
            continue
        lap_times = lap_times_by_driver.get(driver_name) or normalized_lap_times_by_driver.get(
            normalize_driver_label(driver_name),
            {},
        )
        available_laps = sorted(int(lap_no) for lap_no in lap_times.keys() if int(lap_no) > 0)

        fastest_lap = None
        if lap_times:
            fastest_lap_no, fastest_time_s = min(lap_times.items(), key=lambda item: float(item[1]))
            fastest_lap = {
                "lap": int(fastest_lap_no),
                "lap_time_s": round(float(fastest_time_s), 3),
                "lap_time": format_lap_time(float(fastest_time_s)),
            }
        drivers.append(
            {
                "driver": driver_name,
                "team": row.get("team"),
                "position": int(row.get("position", len(drivers) + 1) or (len(drivers) + 1)),
                "laps": available_laps,
                "fastest_lap": fastest_lap,
            }
        )

    payload = {
        "season": season,
        "round": round_no,
        "race": round_payload.get("race"),
        "session": normalized_session,
        "source": source,
        "total_laps": total_laps,
        "drivers": drivers,
    }
    return payload


def _build_openf1_telemetry_trace(
    season: int,
    round_payload: dict,
    session_kind: str,
    driver_name: str,
    requested_lap: str,
) -> dict | None:
    normalized_session = str(session_kind or "race").strip().lower()
    if normalized_session not in {"race", "sprint"}:
        normalized_session = "race"

    openf1_session_name = "Sprint" if normalized_session == "sprint" else "Race"
    openf1_session = openf1.pick_openf1_session(season, round_payload, openf1_session_name)
    if not openf1_session or not openf1_session.get("session_key"):
        return None

    session_key = int(openf1_session["session_key"])
    openf1_drivers = openf1.fetch_openf1("drivers", session_key=session_key)
    number_by_name: dict[str, int] = {}
    number_by_code: dict[str, int] = {}
    team_by_number: dict[int, str] = {}
    for item in openf1_drivers:
        raw_number = item.get("driver_number")
        try:
            number = int(raw_number)
        except (TypeError, ValueError):
            continue
        full_name = str(item.get("full_name", "")).strip()
        acronym = str(item.get("name_acronym", "")).strip().upper()
        if full_name:
            number_by_name[normalize_driver_label(full_name)] = number
        if acronym:
            number_by_code[acronym] = number
        team_name = str(item.get("team_name", "")).strip()
        if team_name:
            team_by_number[number] = team_name

    normalized_driver = normalize_driver_label(driver_name)
    driver_number = number_by_name.get(normalized_driver)
    if driver_number is None:
        code = driver_code_from_name(driver_name)
        driver_number = number_by_code.get(code)
    if driver_number is None:
        return None

    raw_laps = openf1.fetch_openf1(
        "laps",
        session_key=session_key,
        driver_number=driver_number,
        timeout_s=6,
        max_attempts=2,
    )
    lap_rows: list[dict] = []
    for row in raw_laps:
        try:
            lap_no = int(row.get("lap_number", 0) or 0)
        except (TypeError, ValueError):
            continue
        if lap_no <= 0:
            continue
        lap_rows.append(
            {
                "lap_number": lap_no,
                "lap_duration": to_float_or_none(row.get("lap_duration")),
                "date_start": parse_iso8601(row.get("date_start")),
            }
        )
    if not lap_rows:
        return None
    lap_rows.sort(key=lambda item: item["lap_number"])
    available_laps = sorted({int(item["lap_number"]) for item in lap_rows})
    if not available_laps:
        return None

    timed_laps = [item for item in lap_rows if isinstance(item.get("lap_duration"), (int, float)) and item["lap_duration"] > 0]
    fastest_lap = None
    if timed_laps:
        fastest = min(timed_laps, key=lambda item: float(item["lap_duration"]))
        fastest_lap = {
            "lap": int(fastest["lap_number"]),
            "lap_time_s": round(float(fastest["lap_duration"]), 3),
            "lap_time": format_lap_time(float(fastest["lap_duration"])),
        }

    requested_lap_norm = str(requested_lap or "").strip().lower()
    if requested_lap_norm in {"fastest", "fast"}:
        if not fastest_lap:
            return None
        selected_lap = int(fastest_lap["lap"])
    else:
        try:
            selected_lap = int(requested_lap)
        except (TypeError, ValueError):
            return None
        if selected_lap not in available_laps:
            return None

    selected_row = next((item for item in lap_rows if int(item["lap_number"]) == selected_lap), None)
    if selected_row is None:
        return None

    lap_start = selected_row.get("date_start")
    if lap_start is None:
        return None
    lap_duration = selected_row.get("lap_duration")
    if lap_duration is not None and lap_duration > 0:
        lap_end = lap_start + timedelta(seconds=lap_duration)
        window_source = "lap_duration"
    else:
        lap_end = next((item["date_start"] for item in lap_rows if item["lap_number"] == selected_lap + 1), None)
        if lap_end is None or lap_end <= lap_start:
            return None
        window_source = "next_lap_start"

    car_query = {
        "session_key": session_key,
        "driver_number": driver_number,
        "date>": lap_start.isoformat(),
        "date<": lap_end.isoformat(),
    }

    raw_car = openf1.fetch_openf1("car_data", timeout_s=6, max_attempts=2, **car_query)
    car_samples: list[tuple[datetime, dict]] = []
    for row in raw_car:
        ts = parse_iso8601(row.get("date"))
        if ts is None:
            continue
        car_samples.append((ts, row))
    car_samples.sort(key=lambda item: item[0])
    if not car_samples:
        return None

    scoped = [row for ts, row in car_samples if lap_start <= ts < lap_end]
    if not scoped:
        return None

    rows = normalize_car_samples(scoped, season)

    return {
        "team": team_by_number.get(driver_number),
        "selected_lap": selected_lap,
        "available_laps": available_laps,
        "fastest_lap": fastest_lap,
        "samples": downsample_rows(rows),
        "stats": {channel: metric_stats(rows, channel) for channel in ("speed", "gear", "throttle", "brake", "rpm", "drs")},
        "original_samples": len(rows),
        "window_source": window_source,
    }


def build_telemetry_trace(season: int, round_no: int, session: str, driver: str, lap: str) -> dict:
    with request_scope(season) as revision:
        return _build_telemetry_trace(season, round_no, session, driver, lap, revision)


def _build_telemetry_trace(season, round_no, session, driver, lap, revision):
    catalog = build_round_telemetry_catalog(season, round_no, session)
    available_drivers = [item.get("driver") for item in catalog.get("drivers", []) if item.get("driver")]
    resolved_driver = resolve_driver_selection(driver, available_drivers)
    if not resolved_driver:
        raise HTTPException(status_code=404, detail="Driver not found for telemetry selection.")

    driver_entry = next(
        (item for item in catalog.get("drivers", []) if item.get("driver") == resolved_driver),
        None,
    )
    if not driver_entry:
        raise HTTPException(status_code=404, detail="Telemetry driver payload unavailable.")

    available_laps = [int(x) for x in driver_entry.get("laps", []) if isinstance(x, int) and int(x) > 0]

    round_payload = get_round_payload(season, round_no)
    requested_lap = str(lap or "").strip().lower()
    if requested_lap not in {"fastest", "fast"}:
        try:
            int(lap)
        except (TypeError, ValueError):
            raise HTTPException(status_code=400, detail="Lap must be a number or 'fastest'.")

    def load():
        try:
            return _build_openf1_telemetry_trace(
                season=season,
                round_payload=round_payload,
                session_kind=session,
                driver_name=resolved_driver,
                requested_lap=lap,
            )
        except Exception:
            return None

    (openf1_trace,) = cache.TELEMETRY_TRACE_CACHE.load(
        (season, round_no, session, resolved_driver, requested_lap, revision),
        lambda: (load(),),
        ttl_for=lambda result: cache.available_ttl(result[0], cache.TELEMETRY_TRACE_CACHE.ttl),
    )
    notes: list[str] = []

    if openf1_trace and openf1_trace.get("samples"):
        samples = openf1_trace["samples"]
        selected_lap = int(openf1_trace.get("selected_lap") or 0)
        response_available_laps = [
            int(x) for x in (openf1_trace.get("available_laps") or []) if isinstance(x, int) and int(x) > 0
        ]
        fastest_lap_payload = openf1_trace.get("fastest_lap")
        source = "openf1"
    else:
        return {
            "season": season,
            "round": round_no,
            "race": catalog.get("race"),
            "session": catalog.get("session"),
            "source": "unavailable",
            "notes": [],
            "axis": "sample_progress_pct",
            "driver": {
                "name": resolved_driver,
                "team": driver_entry.get("team"),
                "position": driver_entry.get("position"),
            },
            "lap": {
                "requested": lap,
                "selected": None,
                "fastest_lap": driver_entry.get("fastest_lap"),
                "available_laps": available_laps,
            },
            "stats": {
                "speed": {"min": None, "max": None, "avg": None},
                "gear": {"min": None, "max": None, "avg": None},
                "throttle": {"min": None, "max": None, "avg": None},
                "brake": {"min": None, "max": None, "avg": None},
                "rpm": {"min": None, "max": None, "avg": None},
                "drs": {"min": None, "max": None, "avg": None},
            },
            "samples": [],
        }

    return {
        "season": season,
        "round": round_no,
        "race": catalog.get("race"),
        "session": catalog.get("session"),
        "source": source,
        "notes": notes,
        "driver": {
            "name": resolved_driver,
            "team": openf1_trace.get("team") if openf1_trace and openf1_trace.get("team") else driver_entry.get("team"),
            "position": driver_entry.get("position"),
        },
        "lap": {
            "requested": lap,
            "selected": selected_lap,
            "fastest_lap": fastest_lap_payload,
            "available_laps": response_available_laps,
        },
        "stats": openf1_trace["stats"],
        "axis": "sample_progress_pct",
        "quality": {
            "window_source": openf1_trace["window_source"],
            "original_samples": openf1_trace["original_samples"],
            "downsampled": len(samples) < openf1_trace["original_samples"],
            "channel_fill": "none",
        },
        "samples": samples,
    }
