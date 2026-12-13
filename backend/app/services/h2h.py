from __future__ import annotations

from bisect import bisect_left
from datetime import datetime, timedelta

import numpy as np
from fastapi import HTTPException

from ..analytics.drivers import (
    driver_code_from_name,
    resolve_driver_selection,
    normalize_driver_label,
)
from ..analytics.pace import summarize_sector_samples, compute_pace_stats
from ..analytics.timing import format_lap_time, parse_iso8601
from ..core import cache
from ..providers import jolpica, openf1
from ..providers.transport import ProviderError, request_scope, revision_key
from ..season_data import map_driver, normalize_constructor_name
from . import historical
from .seasons import get_round_payload


def _load_openf1_driver_h2h_laps(session_key, driver_number, raw_laps):
    return cache.H2H_DRIVER_CACHE.load(
        (session_key, driver_number, revision_key()),
        lambda: _build_openf1_driver_h2h_laps(session_key, driver_number, raw_laps),
        ttl_for=lambda laps: cache.available_ttl(_has_sector_samples(laps), cache.H2H_DRIVER_CACHE.ttl),
    )


def _has_sector_samples(laps):
    return any(
        sector[field] is not None
        for lap in laps for sector in lap["sectors"]
        for field in ("avg_speed_kph", "avg_throttle_pct", "avg_brake_pct")
    )


def _build_openf1_driver_h2h_laps(session_key, driver_number, session_laps):
    raw_laps = [row for row in session_laps if int(row.get("driver_number", 0) or 0) == driver_number]
    if not raw_laps:
        return []
    raw_car = openf1.fetch_openf1("car_data", session_key=session_key, driver_number=driver_number, timeout_s=8, max_attempts=1)

    car_samples: list[tuple[datetime, dict]] = []
    for row in raw_car:
        ts = parse_iso8601(row.get("date"))
        if ts is None:
            continue
        car_samples.append((ts, row))
    car_samples.sort(key=lambda item: item[0])
    timestamps = [ts for ts, _ in car_samples]

    laps: list[dict] = []
    for row in sorted(raw_laps, key=lambda item: int(item.get("lap_number", 0) or 0)):
        try:
            lap_no = int(row.get("lap_number", 0) or 0)
            lap_time_s = float(row.get("lap_duration"))
        except (TypeError, ValueError):
            continue
        if lap_no <= 0 or not np.isfinite(lap_time_s) or lap_time_s <= 0:
            continue

        try:
            s1 = float(row.get("duration_sector_1"))
        except (TypeError, ValueError):
            s1 = None
        try:
            s2 = float(row.get("duration_sector_2"))
        except (TypeError, ValueError):
            s2 = None
        try:
            s3 = float(row.get("duration_sector_3"))
        except (TypeError, ValueError):
            s3 = None

        sector_durations = [s1, s2, s3]
        has_valid_durations = all(val is not None and np.isfinite(val) and val > 0 for val in sector_durations)
        lap_start = parse_iso8601(row.get("date_start"))

        sectors = []
        if has_valid_durations and lap_start is not None:
            sector_start = lap_start
            for idx, duration in enumerate(sector_durations, start=1):
                sector_end = sector_start + timedelta(seconds=float(duration))
                left = bisect_left(timestamps, sector_start)
                right = bisect_left(timestamps, sector_end, lo=left)
                samples = [sample for _, sample in car_samples[left:right]]
                stats = summarize_sector_samples(samples)
                sectors.append(
                    {
                        "sector": idx,
                        "time_s": round(float(duration), 3),
                        "time": format_lap_time(float(duration)),
                        **stats,
                    }
                )
                sector_start = sector_end
        else:
            for idx, duration in enumerate(sector_durations, start=1):
                valid = duration is not None and np.isfinite(duration) and duration > 0
                sectors.append(
                    {
                        "sector": idx,
                        "time_s": round(float(duration), 3) if valid else None,
                        "time": format_lap_time(float(duration)) if valid else None,
                        "avg_speed_kph": None,
                        "avg_throttle_pct": None,
                        "avg_brake_pct": None,
                    }
                )

        laps.append(
            {
                "lap": lap_no,
                "lap_time_s": round(lap_time_s, 3),
                "lap_time": format_lap_time(lap_time_s),
                "sectors": sectors,
            }
        )

    return laps


def _fallback_h2h_laps_from_jolpica(
    season: int,
    round_no: int,
    driver_a: str,
    driver_b: str,
    session_kind: str = "race",
) -> tuple[list[dict], list[dict]]:
    normalized_session = str(session_kind or "race").strip().lower()
    raw_results = jolpica.load_official_results_rows(season, round_no, normalized_session)
    driver_id_to_name: dict[str, str] = {}
    for row in raw_results:
        driver = row.get("Driver", {})
        driver_id = driver.get("driverId")
        driver_name = map_driver(driver) if driver else None
        if driver_id and driver_name:
            driver_id_to_name[driver_id] = driver_name
    try:
        # Jolpica lap endpoint is race-oriented; sprint fallback may be sparse.
        lap_times_by_driver, _ = jolpica.load_lap_times_by_driver(season, round_no, driver_id_to_name)
    except Exception:
        lap_times_by_driver = {}

    def _to_rows(driver_name: str) -> list[dict]:
        rows = []
        for lap_no, lap_time_s in sorted((lap_times_by_driver.get(driver_name) or {}).items()):
            rows.append(
                {
                    "lap": int(lap_no),
                    "lap_time_s": round(float(lap_time_s), 3),
                    "lap_time": format_lap_time(float(lap_time_s)),
                    "sectors": [
                        {"sector": 1, "time_s": None, "time": None, "avg_speed_kph": None, "avg_throttle_pct": None, "avg_brake_pct": None},
                        {"sector": 2, "time_s": None, "time": None, "avg_speed_kph": None, "avg_throttle_pct": None, "avg_brake_pct": None},
                        {"sector": 3, "time_s": None, "time": None, "avg_speed_kph": None, "avg_throttle_pct": None, "avg_brake_pct": None},
                    ],
                }
            )
        return rows

    return _to_rows(driver_a), _to_rows(driver_b)


def build_h2h_payload(
    season: int,
    round_no: int,
    driver_a: str | None,
    driver_b: str | None,
    session_kind: str = "race",
) -> dict:
    with request_scope(season) as revision:
        return _get_h2h_payload(season, round_no, driver_a, driver_b, session_kind, revision)


def _get_h2h_payload(season, round_no, driver_a, driver_b, session_kind, revision):
    normalized_session = str(session_kind or "race").strip().lower()
    if normalized_session not in {"race", "sprint"}:
        normalized_session = "race"
    round_payload = get_round_payload(season, round_no)
    rows_source = round_payload.get("sprint") if normalized_session == "sprint" else round_payload.get("results")
    rows = sorted(rows_source or [], key=lambda row: int(row.get("position", 999) or 999))
    if not rows:
        raw_rows = jolpica.load_official_results_rows(season, round_no, normalized_session)
        parsed_rows = []
        for item in raw_rows:
            driver_info = item.get("Driver", {})
            parsed_rows.append(
                {
                    "position": int(item.get("position", 999) or 999),
                    "driver": map_driver(driver_info) if driver_info else None,
                    "team": normalize_constructor_name(season, item.get("Constructor", {}).get("name")),
                }
            )
        rows = sorted([r for r in parsed_rows if r.get("driver")], key=lambda row: int(row.get("position", 999) or 999))
    if not rows:
        try:
            rows = openf1.load_openf1_session_driver_rows(season, round_payload, normalized_session)
        except ProviderError:
            rows = []

    available_drivers = [item.get("driver") for item in rows]
    available_drivers = [name for name in available_drivers if isinstance(name, str) and name.strip()]
    if len(available_drivers) < 2:
        raise HTTPException(status_code=404, detail="Not enough drivers available for H2H comparison.")

    resolved_a = resolve_driver_selection(driver_a, available_drivers)
    fallback_b = available_drivers[1] if len(available_drivers) > 1 else available_drivers[0]
    resolved_b = resolve_driver_selection(driver_b, available_drivers) or fallback_b

    if not resolved_a or not resolved_b:
        raise HTTPException(status_code=404, detail="Driver selection not found in this round.")
    if resolved_a == resolved_b:
        raise HTTPException(status_code=400, detail="Choose two different drivers for H2H.")

    local = historical.open_session(season, round_no, normalized_session)
    payload = cache.H2H_CACHE.load(
        (season, round_no, normalized_session, resolved_a, resolved_b, revision, local and local.revision),
        lambda: _compare_drivers(season, round_no, normalized_session, resolved_a, resolved_b, rows, available_drivers, round_payload, local),
        ttl_for=lambda result: cache.available_ttl(
            result and (result.get("historical_revision") or (
                _has_sector_samples(result["lap_times"]["driver_a_laps"])
                and _has_sector_samples(result["lap_times"]["driver_b_laps"])
            )),
            cache.H2H_CACHE.ttl,
        ),
    )
    if payload is None:
        raise HTTPException(status_code=404, detail="Sprint comparison timing unavailable.")
    return payload


def _historical_laps(driver):
    laps = []
    for row in sorted(driver.get("laps", []), key=lambda item: item["lap"]):
        if row["lap_us"] is None and not any(row["sectors_us"]):
            continue
        duration = row["lap_us"] / 1_000_000 if row["lap_us"] is not None else None
        sectors = []
        for index, value in enumerate(row["sectors_us"], 1):
            seconds = value / 1_000_000 if value is not None else None
            sectors.append({
                "sector": index, "time_s": seconds, "time": format_lap_time(seconds),
                "avg_speed_kph": None, "avg_throttle_pct": None, "avg_brake_pct": None,
            })
        laps.append({"lap": row["lap"], "lap_time_s": duration,
                     "lap_time": format_lap_time(duration), "sectors": sectors})
    return laps


def _provider_laps(season, round_no, normalized_session, resolved_a, resolved_b, round_payload):
    laps_a: list[dict] = []
    laps_b: list[dict] = []
    source = "openf1"
    notes = []

    try:
        openf1_session_name = "Sprint" if normalized_session == "sprint" else "Race"
        openf1_session = openf1.pick_openf1_session(season, round_payload, openf1_session_name)
        if not openf1_session or not openf1_session.get("session_key"):
            raise RuntimeError("OpenF1 session key unavailable")
        session_key = int(openf1_session["session_key"])
        openf1_drivers = openf1.fetch_openf1("drivers", session_key=session_key)

        number_by_name: dict[str, int] = {}
        number_by_code: dict[str, int] = {}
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

        def _resolve_driver_number(driver_name: str) -> int | None:
            normalized = normalize_driver_label(driver_name)
            if normalized in number_by_name:
                return number_by_name[normalized]
            code = driver_code_from_name(driver_name)
            return number_by_code.get(code)

        number_a = _resolve_driver_number(resolved_a)
        number_b = _resolve_driver_number(resolved_b)
        if number_a is None or number_b is None:
            raise RuntimeError("Driver numbers unavailable in OpenF1")

        raw_laps = openf1.fetch_openf1("laps", session_key=session_key, timeout_s=6, max_attempts=2)
        laps_a = _load_openf1_driver_h2h_laps(session_key, number_a, raw_laps)
        laps_b = _load_openf1_driver_h2h_laps(session_key, number_b, raw_laps)
        if not laps_a or not laps_b:
            raise RuntimeError("OpenF1 laps unavailable")
    except Exception:
        if normalized_session == "sprint":
            return None
        source = "jolpica"
        notes.append("OpenF1 sector data unavailable. Sector dominance speed/throttle/brake metrics are disabled for this request.")
        laps_a, laps_b = _fallback_h2h_laps_from_jolpica(season, round_no, resolved_a, resolved_b, normalized_session)

    return laps_a, laps_b, source, notes


def _compare_drivers(season, round_no, normalized_session, resolved_a, resolved_b, rows, available_drivers, round_payload, local):
    results_by_driver = {item.get("driver"): item for item in rows}
    team_a = (results_by_driver.get(resolved_a) or {}).get("team")
    team_b = (results_by_driver.get(resolved_b) or {}).get("team")

    historical_revision = None
    if local:
        drivers = local.observations(rows)
        laps_a = _historical_laps(drivers.get(resolved_a, {}))
        laps_b = _historical_laps(drivers.get(resolved_b, {}))
        timed_a = {row["lap"] for row in laps_a if row["lap_time_s"] is not None}
        if any(row["lap"] in timed_a and row["lap_time_s"] is not None for row in laps_b):
            historical_revision = local.revision
            source = local.source
            notes = [local.manifest["provenance"]["timing"]]
    if not historical_revision:
        pair = _provider_laps(season, round_no, normalized_session, resolved_a, resolved_b, round_payload)
        if pair is None:
            return None
        laps_a, laps_b, source, notes = pair

    lap_map_a = {int(item["lap"]): item for item in laps_a if item.get("lap") is not None}
    lap_map_b = {int(item["lap"]): item for item in laps_b if item.get("lap") is not None}
    common_laps = sorted(set(lap_map_a.keys()) & set(lap_map_b.keys()))
    lap_rows = []
    for lap_no in common_laps:
        time_a = lap_map_a[lap_no].get("lap_time_s")
        time_b = lap_map_b[lap_no].get("lap_time_s")
        delta = None
        if isinstance(time_a, (int, float)) and isinstance(time_b, (int, float)):
            delta = float(time_a) - float(time_b)
        lap_rows.append(
            {
                "lap": lap_no,
                "driver_a_lap_s": round(float(time_a), 3) if isinstance(time_a, (int, float)) else None,
                "driver_b_lap_s": round(float(time_b), 3) if isinstance(time_b, (int, float)) else None,
                "driver_a_lap": format_lap_time(float(time_a)) if isinstance(time_a, (int, float)) else None,
                "driver_b_lap": format_lap_time(float(time_b)) if isinstance(time_b, (int, float)) else None,
                "delta_s": round(delta, 3) if delta is not None else None,
            }
        )

    lap_times_a = [float(item["lap_time_s"]) for item in laps_a if isinstance(item.get("lap_time_s"), (int, float))]
    lap_times_b = [float(item["lap_time_s"]) for item in laps_b if isinstance(item.get("lap_time_s"), (int, float))]

    def _fastest_slowest(laps: list[dict]) -> dict:
        timed = [item for item in laps if isinstance(item.get("lap_time_s"), (int, float))]
        if not timed:
            return {"fastest": None, "slowest": None}
        fastest = min(timed, key=lambda item: float(item["lap_time_s"]))
        slowest = max(timed, key=lambda item: float(item["lap_time_s"]))
        return {
            "fastest": {
                "lap": int(fastest["lap"]),
                "lap_time_s": round(float(fastest["lap_time_s"]), 3),
                "lap_time": format_lap_time(float(fastest["lap_time_s"])),
            },
            "slowest": {
                "lap": int(slowest["lap"]),
                "lap_time_s": round(float(slowest["lap_time_s"]), 3),
                "lap_time": format_lap_time(float(slowest["lap_time_s"])),
            },
        }

    extremes_a = _fastest_slowest(laps_a)
    extremes_b = _fastest_slowest(laps_b)

    payload = {
        "season": season,
        "round": round_no,
        "race": round_payload.get("race"),
        "session": normalized_session,
        "source": source,
        "notes": notes,
        "drivers": {
            "driver_a": {"name": resolved_a, "team": team_a},
            "driver_b": {"name": resolved_b, "team": team_b},
        },
        "available_drivers": [
            {"name": name, "team": (results_by_driver.get(name) or {}).get("team")}
            for name in available_drivers
        ],
        "lap_times": {
            "common_laps": lap_rows,
            "driver_a_laps": laps_a,
            "driver_b_laps": laps_b,
            "pace": {
                "driver_a": compute_pace_stats(lap_times_a),
                "driver_b": compute_pace_stats(lap_times_b),
            },
        },
        "track_dominance": {
            "driver_a": {
                "fastest_lap": extremes_a["fastest"],
                "slowest_lap": extremes_a["slowest"],
                "laps": laps_a,
            },
            "driver_b": {
                "fastest_lap": extremes_b["fastest"],
                "slowest_lap": extremes_b["slowest"],
                "laps": laps_b,
            },
            "sectors_available": all(
                any(sector["time_s"] is not None for lap in laps for sector in lap["sectors"])
                for laps in (laps_a, laps_b)
            ),
        },
    }
    if historical_revision:
        payload["historical_revision"] = historical_revision
    return payload
