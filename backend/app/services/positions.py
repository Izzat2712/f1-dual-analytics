from __future__ import annotations

import hashlib
import json
import logging
import os
import time

import numpy as np

from ..analytics.drivers import normalize_driver_name_key, resolve_canonical_driver_name
from ..analytics.positions import (
    build_positions_from_lap_times,
    empty_positions_payload,
    canonicalize_position_rows,
    reconstruct_positions_from_lap_times,
    repair_cached_positions_payload,
)
from ..analytics.timing import (
    expected_lap_count,
    is_classified_finisher_status,
    parse_lap_time_to_seconds,
)
from ..core import cache
from ..core.config import external_round_no
from ..providers import jolpica, openf1
from ..providers.transport import request_deadline, request_scope
from ..season_data import SUPPORTED_SEASONS, map_driver, normalize_constructor_name
from . import historical
from .seasons import get_round_payload


def _fallback_positions(round_payload: dict, season: int, round_no: int, session_kind: str = "race") -> dict:
    normalized_session = str(session_kind or "race").strip().lower()
    if normalized_session not in {"race", "sprint"}:
        normalized_session = "race"
    session_rows = round_payload.get("sprint") if normalized_session == "sprint" else round_payload.get("results")
    results = sorted(session_rows or [], key=lambda r: int(r.get("position", 999)))
    drivers = [row["driver"] for row in results]
    if not drivers:
        return {
            "season": season,
            "round": round_no,
            "race": round_payload.get("race"),
            "session": normalized_session,
            "drivers": [],
            "laps": [],
        }

    start_positions = {}
    if normalized_session == "sprint":
        sprint_qualifying = round_payload.get("sprint_qualifying") or []
        sq_by_driver = {row.get("driver"): int(row.get("position", 0) or 0) for row in sprint_qualifying if row.get("driver")}
        for row in results:
            sq_grid = int(sq_by_driver.get(row["driver"], 0) or 0)
            start_positions[row["driver"]] = max(1, sq_grid or int(row.get("position", 0) or 1))
    else:
        start_positions = {row["driver"]: max(1, int(row.get("grid", row["position"]))) for row in results}
    finish_positions = {row["driver"]: max(1, int(row["position"])) for row in results}
    total_laps = expected_lap_count(season, round_no, jolpica.load_official_results_rows(season, round_no, normalized_session)) or (24 if normalized_session == "sprint" else 57)
    rows: list[dict] = []

    for lap in range(1, total_laps + 1):
        progress = (lap - 1) / max(total_laps - 1, 1)
        scores = []
        for idx, driver in enumerate(drivers):
            start_pos = start_positions[driver]
            finish_pos = finish_positions[driver]
            trend = start_pos + ((finish_pos - start_pos) * progress)
            wiggle = np.sin((lap + idx * 3) / 4.2) * (1.8 * (1.0 - progress))
            score = trend + wiggle
            scores.append((driver, score))
        scores.sort(key=lambda item: (item[1], item[0]))
        row = {"lap": lap}
        for pos, (driver, _) in enumerate(scores, start=1):
            row[driver] = pos
        rows.append(row)

    return {
        "season": season,
        "round": round_no,
        "race": round_payload.get("race"),
        "session": normalized_session,
        "drivers": [
            {"driver": d, "team": next((r["team"] for r in results if r["driver"] == d), None)}
            for d in drivers
        ],
        "laps": rows,
        "dnf_drivers": [
            r["driver"]
            for r in results
            if not is_classified_finisher_status(r.get("status"))
        ],
        "source": "synthetic",
    }


logger = logging.getLogger(__name__)
# A fresh checkout can give the season and its published legacy files unrelated mtimes.
_PUBLISHED_SEASON_REVISIONS = {season: cache.season_revision(season) for season in SUPPORTED_SEASONS}


def build_round_positions(season: int, round_no: int, session_kind: str = "race", *, persist: bool = True) -> dict:
    payload, _ = _get_round_positions(season, round_no, session_kind, persist)
    return payload


def warm_round_positions(season: int, round_no: int) -> str:
    payload, cached = _get_round_positions(season, round_no, "race", False)
    return "memory" if cached and cache.has_position_observations(payload) else str(payload.get("source", "upstream")).lower()


def _get_round_positions(season, round_no, session_kind, persist):
    normalized_session = str(session_kind or "race").strip().lower()
    if normalized_session not in {"race", "sprint"}:
        normalized_session = "race"
    target = cache.positions_cache_file(season, round_no, normalized_session)
    strict = os.environ.get("UPDATE_GP_STRICT_TIMING") == "1"

    with request_scope(season) as revision:
        round_payload = get_round_payload(season, round_no)
        disk_revision = cache.file_revision(target)
        local = historical.open_session(season, round_no, normalized_session)
        # Warmup indexes the first five fields and ignores the selection policy.
        policy = (strict, local.revision) if local else strict
        key = (season, round_no, normalized_session, revision, disk_revision, policy)

        cached = True

        def load():
            nonlocal cached
            cached = False
            if disk_revision is not None:
                disk = cache.load_positions_from_disk(season, round_no, normalized_session)
                if disk and _matches_round(disk, round_payload, revision, disk_revision):
                    stored = {name: value for name, value in disk.items() if name != "round_revision"}
                    if disk.get("round_revision"):
                        return stored, False
                    repaired = repair_cached_positions_payload(stored, round_payload, normalized_session)
                    if cache.has_position_observations(repaired):
                        return repaired, True
            if local:
                observed = _historical_positions(local, round_payload, season, round_no, normalized_session)
                if cache.has_position_observations(observed):
                    return observed, False
            payload = _fetch_round_positions(season, round_no, normalized_session, round_payload, strict)
            if not cache.has_position_observations(payload):
                return empty_positions_payload(round_payload, season, round_no, normalized_session), False
            return payload, True

        try:
            payload, needs_write = cache.POSITIONS_CACHE.load(
                key, load,
                ttl_for=lambda value: cache.available_ttl(cache.has_position_observations(value[0]), cache.POSITIONS_CACHE.ttl),
                wait_timeout=None if strict else max(0, request_deadline(22) - time.monotonic()),
            )
        except TimeoutError:
            return empty_positions_payload(round_payload, season, round_no, normalized_session), False
        if (
            persist and needs_write
            and cache.season_revision(season) == revision and cache.file_revision(target) == disk_revision
        ):
            cache.save_positions_to_disk(payload, _round_revision(round_payload, normalized_session))
        return payload, cached


def _historical_positions(local, round_payload, season, round_no, session):
    rows = round_payload.get("sprint" if session == "sprint" else "results") or []
    observations = local.observations(rows)
    if not observations:
        return {}
    positions = {}
    completed = {}
    max_position = 0
    for name, driver in observations.items():
        for lap in driver["laps"]:
            number = lap["lap"]
            if lap["position"] is not None:
                positions.setdefault(number, {"lap": number})[name] = lap["position"]
                max_position = max(max_position, lap["position"])
        if driver["laps"]:
            completed[name] = max(lap["lap"] for lap in driver["laps"])
    return {
        "season": season, "round": round_no, "race": round_payload.get("race"), "session": session,
        "source": local.source, "historical_revision": local.revision,
        "drivers": [{"driver": r["driver"], "team": r.get("team")} for r in rows if r["driver"] in completed],
        "laps": [positions[n] for n in sorted(positions)],
        "max_position": max_position,
        "dnf_drivers": [r["driver"] for r in rows if r["driver"] in completed
                        and r.get("status") and not is_classified_finisher_status(r["status"])],
        "completed_laps_by_driver": completed,
        "quality": {"positions_method": "reconstructed", "carried_forward_laps": [],
                    "position_source": local.manifest["provenance"]["position"]},
    }


def _round_revision(round_payload, session):
    fields = ("race", "date", "track")
    fields += ("sprint", "sprint_qualifying") if session == "sprint" else ("results",)
    inputs = {field: round_payload.get(field) for field in fields}
    encoded = json.dumps(inputs, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(encoded).hexdigest()


def _matches_round(disk, round_payload, season_revision, disk_revision):
    if str(disk.get("source", "")).lower() in {"synthetic", "unavailable"} or not disk.get("laps"):
        return False
    recorded_revision = disk.get("round_revision")
    if recorded_revision is not None:
        return recorded_revision == _round_revision(round_payload, disk.get("session", "race"))
    # Keep published legacy files usable at boot. After a snapshot update, require
    # a matching fingerprint or a legacy file written after that snapshot.
    return season_revision is not None and (
        season_revision == _PUBLISHED_SEASON_REVISIONS.get(disk.get("season"))
        or disk_revision[0] >= season_revision[0]
    )


def _fetch_round_positions(season, round_no, normalized_session, round_payload, strict_timing):
    race = round_payload.get("race")
    session_rows = round_payload.get("sprint") if normalized_session == "sprint" else round_payload.get("results")
    try:
        raw_results = jolpica.load_official_results_rows(season, round_no, normalized_session)
        target_laps = expected_lap_count(season, round_no, raw_results)

        driver_id_to_name: dict[str, str] = {}
        driver_team_map: dict[str, str] = {}
        session_driver_names = {
            normalize_driver_name_key(row.get("driver")): row.get("driver")
            for row in session_rows or []
            if row.get("driver")
        }
        for row in raw_results:
            driver = row.get("Driver", {})
            driver_id = driver.get("driverId")
            driver_name = map_driver(driver) if driver else None
            session_name = resolve_canonical_driver_name(driver_name, session_driver_names)
            if session_name:
                driver_name = session_name
            if driver_id and driver_name:
                driver_id_to_name[driver_id] = driver_name
            if driver_name:
                driver_team_map[driver_name] = normalize_constructor_name(season, row.get("Constructor", {}).get("name"))

        for result in session_rows or []:
            driver_team_map.setdefault(result["driver"], result.get("team"))

        if normalized_session == "sprint":
            openf1_lap_times, openf1_max_lap = openf1.load_openf1_lap_times_by_driver(
                season, round_payload, normalized_session, ingestion=strict_timing,
            )
            total_laps = target_laps or openf1_max_lap
            if not openf1_lap_times or total_laps <= 0:
                return empty_positions_payload(round_payload, season, round_no, normalized_session)
            payload = build_positions_from_lap_times(
                round_payload=round_payload,
                season=season,
                round_no=round_no,
                session_kind=normalized_session,
                session_rows=session_rows or [],
                driver_team_map=driver_team_map,
                lap_times_by_driver=openf1_lap_times,
                target_laps=total_laps,
                source="openf1",
            )
            return payload

        live_round = external_round_no(season, round_no)
        if live_round is None:
            return empty_positions_payload(round_payload, season, round_no, normalized_session)

        first_page = jolpica.fetch_positions_fast(f"{season}/{live_round}/laps.json", limit=100, offset=0)
        first_mr = first_page.get("MRData", {})
        try:
            total_rows = int(first_mr.get("total", 0))
            limit_rows = max(1, int(first_mr.get("limit", 100)))
        except (TypeError, ValueError):
            total_rows = 0
            limit_rows = 100

        all_pages = [first_page]
        for offset in range(limit_rows, total_rows, limit_rows):
            all_pages.append(jolpica.fetch_positions_fast(f"{season}/{live_round}/laps.json", limit=limit_rows, offset=offset))

        lap_map: dict[int, dict] = {}
        lap_timing_seconds: dict[int, dict[str, float]] = {}
        timing_keys: set[tuple[int, str]] = set()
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
                lap_row = lap_map.setdefault(lap_no, {"lap": lap_no})
                timing_row = lap_timing_seconds.setdefault(lap_no, {})
                for timing in lap.get("Timings", []):
                    if strict_timing:
                        timing_keys.add((lap_no, timing["driverId"]))
                    driver_name = driver_id_to_name.get(timing.get("driverId", ""))
                    if not driver_name:
                        continue
                    lap_time_s = parse_lap_time_to_seconds(timing.get("time"))
                    if lap_time_s is not None:
                        timing_row[driver_name] = lap_time_s
                    try:
                        position = int(timing.get("position"))
                    except (TypeError, ValueError):
                        continue
                    lap_row[driver_name] = position

        if strict_timing and (
            target_laps <= 0
            or not set(range(1, target_laps + 1)).issubset(lap_map)
            or len(timing_keys) != total_rows
        ):
            lap_map.clear()
        laps = [lap_map[n] for n in sorted(lap_map.keys())]
        if not laps or not (any(len(row) > 1 for row in laps) or any(lap_timing_seconds.values())):
            openf1_lap_times, openf1_max_lap = openf1.load_openf1_lap_times_by_driver(
                season, round_payload, normalized_session, ingestion=strict_timing,
            )
            total_laps = target_laps or openf1_max_lap
            if not openf1_lap_times or total_laps <= 0:
                return empty_positions_payload(round_payload, season, round_no, normalized_session)
            payload = build_positions_from_lap_times(
                round_payload=round_payload,
                season=season,
                round_no=round_no,
                session_kind=normalized_session,
                session_rows=session_rows or [],
                driver_team_map=driver_team_map,
                lap_times_by_driver=openf1_lap_times,
                target_laps=total_laps,
                source="openf1",
            )
            return payload

        carried_laps = []
        if target_laps > 0:
            normalized = []
            previous_row: dict | None = None
            for lap_no in range(1, target_laps + 1):
                source = lap_map.get(lap_no)
                if source is not None:
                    row = dict(source)
                    previous_row = row
                else:
                    row = {"lap": lap_no}
                    if previous_row is not None:
                        carried_laps.append(lap_no)
                        for field, value in previous_row.items():
                            if field != "lap":
                                row[field] = value
                    previous_row = row
                normalized.append(row)
            laps = normalized

        rows: list[dict] = []
        max_position = 0
        parsed_any_positions = False
        for lap in laps:
            row = {"lap": int(lap["lap"])}
            for driver_name, position in lap.items():
                if driver_name == "lap":
                    continue
                if not isinstance(position, int):
                    continue
                parsed_any_positions = True
                row[driver_name] = position
                max_position = max(max_position, position)
            rows.append(row)

        if not parsed_any_positions and target_laps > 0:
            rows = reconstruct_positions_from_lap_times(lap_timing_seconds, target_laps)
            for row in rows:
                for driver_name, position in row.items():
                    if driver_name == "lap" or not isinstance(position, int):
                        continue
                    max_position = max(max_position, position)

        rows = canonicalize_position_rows(rows, session_driver_names)

        grid_order = []
        for r in session_rows or []:
            grid = int(r.get("grid", 0) or 0)
            if grid <= 0:
                grid = int(r.get("position", 999) or 999)
            grid_order.append((r["driver"], grid))
        grid_order.sort(key=lambda item: (item[1], item[0]))
        if grid_order:
            lap0 = {"lap": 0}
            for idx, (driver_name, _) in enumerate(grid_order, start=1):
                lap0[driver_name] = idx
            rows = [lap0, *rows]
            max_position = max(max_position, len(grid_order))

        lap1 = rows[0] if rows else {}
        started_drivers = [
            driver_name
            for driver_name, pos in sorted(
                ((k, v) for k, v in lap1.items() if k != "lap" and isinstance(v, int)),
                key=lambda item: (item[1], item[0]),
            )
        ]
        finish_order = [r["driver"] for r in sorted(session_rows or [], key=lambda x: int(x["position"]))]
        drivers_in_finish_order = []
        seen = set()
        for name in started_drivers + finish_order:
            if name in seen:
                continue
            seen.add(name)
            drivers_in_finish_order.append(name)
        payload = {
            "season": season,
            "round": round_no,
            "race": race,
            "session": normalized_session,
            "drivers": [
                {"driver": driver, "team": driver_team_map.get(driver)}
                for driver in drivers_in_finish_order
            ],
            "laps": rows,
            "max_position": max_position or len(drivers_in_finish_order),
            "dnf_drivers": [
                r["driver"]
                for r in session_rows or []
                if not is_classified_finisher_status(r.get("status"))
            ],
            "completed_laps_by_driver": {
                driver_name: max(
                    (int(lap_no) for lap_no, lap_values in lap_timing_seconds.items() if driver_name in (lap_values or {})),
                    default=0,
                )
                for driver_name in driver_team_map.keys()
            },
            "source": "jolpica",
            "quality": {
                "positions_method": "reported" if parsed_any_positions else "reconstructed_from_lap_times",
                "carried_forward_laps": carried_laps if parsed_any_positions else [],
            },
        }
        return payload
    except Exception as exc:
        logger.info("Positions unavailable for %s round %s %s (%s)", season, round_no, normalized_session, type(exc).__name__)
        return empty_positions_payload(round_payload, season, round_no, normalized_session)
