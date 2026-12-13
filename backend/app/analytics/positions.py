from __future__ import annotations

import numpy as np

from ..analytics.drivers import normalize_driver_name_key, resolve_canonical_driver_name
from ..analytics.timing import is_classified_finisher_status


def canonicalize_position_rows(
    rows: list[dict],
    canonical_names: dict[str, str],
) -> list[dict]:
    normalized_rows: list[dict] = []
    for row in rows:
        normalized_row = {"lap": row.get("lap")}
        for key, value in row.items():
            if key == "lap":
                continue
            canonical_key = resolve_canonical_driver_name(key, canonical_names) or key
            normalized_row[canonical_key] = value
        normalized_rows.append(normalized_row)
    return normalized_rows


def repair_cached_positions_payload(
    payload: dict,
    round_payload: dict,
    session_kind: str = "race",
) -> dict:
    normalized_session = str(session_kind or "race").strip().lower()
    if normalized_session not in {"race", "sprint"}:
        normalized_session = "race"

    session_rows = round_payload.get("sprint") if normalized_session == "sprint" else round_payload.get("results")
    normalized_session_rows = [row for row in (session_rows or []) if row.get("driver")]
    session_driver_names = {
        normalize_driver_name_key(row.get("driver")): row.get("driver")
        for row in normalized_session_rows
        if row.get("driver")
    }
    if not session_driver_names:
        return payload

    normalized_laps = canonicalize_position_rows(
        [row for row in (payload.get("laps") or []) if isinstance(row, dict)],
        session_driver_names,
    )
    grid_order = []
    for row in normalized_session_rows:
        try:
            grid = int(row.get("grid", 0) or 0)
        except (TypeError, ValueError):
            grid = 0
        if grid <= 0:
            try:
                grid = int(row.get("position", 999) or 999)
            except (TypeError, ValueError):
                grid = 999
        grid_order.append((row["driver"], grid))
    grid_order.sort(key=lambda item: (item[1], item[0]))
    if grid_order:
        lap0 = {"lap": 0}
        for idx, (driver_name, _) in enumerate(grid_order, start=1):
            lap0[driver_name] = idx
        first_lap_value = normalized_laps[0].get("lap") if normalized_laps else None
        try:
            first_lap_no = int(first_lap_value) if first_lap_value is not None else -1
        except (TypeError, ValueError):
            first_lap_no = -1
        if normalized_laps and first_lap_no == 0:
            normalized_laps[0] = lap0
        else:
            normalized_laps = [lap0, *normalized_laps]

    deduped_laps: list[dict] = []
    seen_laps: set[int] = set()
    for row in normalized_laps:
        raw_lap_value = row.get("lap")
        try:
            lap_no = int(raw_lap_value) if raw_lap_value is not None else -1
        except (TypeError, ValueError):
            continue
        if lap_no in seen_laps:
            continue
        seen_laps.add(lap_no)
        deduped_laps.append(row)
    normalized_laps = deduped_laps

    team_by_driver = {row["driver"]: row.get("team") for row in normalized_session_rows}
    completed_laps_by_driver: dict[str, int] = {}
    for driver_name, lap_count in (payload.get("completed_laps_by_driver") or {}).items():
        canonical = resolve_canonical_driver_name(driver_name, session_driver_names) or driver_name
        try:
            lap_value = int(lap_count or 0)
        except (TypeError, ValueError):
            continue
        completed_laps_by_driver[canonical] = max(completed_laps_by_driver.get(canonical, 0), lap_value)
    for row in normalized_session_rows:
        completed_laps_by_driver.setdefault(row["driver"], 0)

    drivers = []
    seen_drivers = set()
    for item in payload.get("drivers") or []:
        if not isinstance(item, dict):
            continue
        canonical = resolve_canonical_driver_name(item.get("driver"), session_driver_names)
        if not canonical or canonical in seen_drivers:
            continue
        seen_drivers.add(canonical)
        drivers.append({"driver": canonical, "team": team_by_driver.get(canonical) or item.get("team")})
    for row in normalized_session_rows:
        driver_name = row["driver"]
        if driver_name in seen_drivers:
            continue
        seen_drivers.add(driver_name)
        drivers.append({"driver": driver_name, "team": team_by_driver.get(driver_name)})

    max_position = 0
    try:
        max_position = int(payload.get("max_position", 0) or 0)
    except (TypeError, ValueError):
        max_position = 0
    for row in normalized_laps:
        for key, value in row.items():
            if key == "lap":
                continue
            if isinstance(value, int):
                max_position = max(max_position, value)
    max_position = max(max_position, len(drivers))

    return {
        **payload,
        "session": normalized_session,
        "drivers": drivers,
        "laps": normalized_laps,
        "max_position": max_position,
        "dnf_drivers": [
            row["driver"]
            for row in normalized_session_rows
            if not is_classified_finisher_status(row.get("status"))
        ],
        "completed_laps_by_driver": completed_laps_by_driver,
    }


def reconstruct_positions_from_lap_times(
    lap_timings: dict[int, dict[str, float]],
    target_laps: int,
) -> list[dict]:
    cumulative_times: dict[str, float] = {}
    completed_laps: dict[str, int] = {}
    rows: list[dict] = []

    for lap_no in range(1, target_laps + 1):
        for driver_name, lap_time_s in lap_timings.get(lap_no, {}).items():
            cumulative_times[driver_name] = cumulative_times.get(driver_name, 0.0) + lap_time_s
            completed_laps[driver_name] = lap_no

        ranked = sorted(
            (
                driver_name
                for driver_name, completed_lap in completed_laps.items()
                if completed_lap > 0 and completed_lap <= lap_no
            ),
            key=lambda driver_name: (
                -completed_laps.get(driver_name, 0),
                cumulative_times.get(driver_name, float("inf")),
                driver_name,
            ),
        )
        row = {"lap": lap_no}
        for position, driver_name in enumerate(ranked, start=1):
            row[driver_name] = position
        rows.append(row)

    return rows


def empty_positions_payload(round_payload: dict, season: int, round_no: int, session_kind: str = "race") -> dict:
    normalized_session = str(session_kind or "race").strip().lower()
    if normalized_session not in {"race", "sprint"}:
        normalized_session = "race"
    return {
        "season": season,
        "round": round_no,
        "race": round_payload.get("race"),
        "session": normalized_session,
        "drivers": [],
        "laps": [],
        "dnf_drivers": [],
        "completed_laps_by_driver": {},
        "source": "unavailable",
    }


def build_positions_from_lap_times(
    round_payload: dict,
    season: int,
    round_no: int,
    session_kind: str,
    session_rows: list[dict],
    driver_team_map: dict[str, str],
    lap_times_by_driver: dict[str, dict[int, float]],
    target_laps: int,
    source: str,
) -> dict:
    normalized_session = str(session_kind or "race").strip().lower()
    if normalized_session not in {"race", "sprint"}:
        normalized_session = "race"

    session_driver_names = {
        normalize_driver_name_key(row.get("driver")): row.get("driver")
        for row in session_rows or []
        if row.get("driver")
    }

    lap_timings_by_lap: dict[int, dict[str, float]] = {}
    for driver_name, laps_by_no in (lap_times_by_driver or {}).items():
        if not driver_name:
            continue
        for lap_no, lap_time_s in (laps_by_no or {}).items():
            try:
                lap_idx = int(lap_no)
                lap_time = float(lap_time_s)
            except (TypeError, ValueError):
                continue
            if lap_idx <= 0 or not np.isfinite(lap_time) or lap_time <= 0:
                continue
            lap_timings_by_lap.setdefault(lap_idx, {})[driver_name] = lap_time

    rows = reconstruct_positions_from_lap_times(lap_timings_by_lap, target_laps)
    rows = canonicalize_position_rows(rows, session_driver_names)
    if not rows:
        return empty_positions_payload(round_payload, season, round_no, normalized_session)

    grid_order: list[tuple[str, int]] = []
    if normalized_session == "sprint":
        sprint_grid_rows = round_payload.get("sprint_qualifying") or []
        for row in sprint_grid_rows:
            driver_name = row.get("driver")
            if not driver_name:
                continue
            try:
                grid = int(row.get("position", 999) or 999)
            except (TypeError, ValueError):
                grid = 999
            grid_order.append((driver_name, grid))
    else:
        for row in session_rows or []:
            driver_name = row.get("driver")
            if not driver_name:
                continue
            try:
                grid = int(row.get("grid", 0) or 0)
            except (TypeError, ValueError):
                grid = 0
            if grid <= 0:
                try:
                    grid = int(row.get("position", 999) or 999)
                except (TypeError, ValueError):
                    grid = 999
            grid_order.append((driver_name, grid))
    grid_order.sort(key=lambda item: (item[1], item[0]))

    max_position = 0
    for row in rows:
        for driver_name, position in row.items():
            if driver_name == "lap" or not isinstance(position, int):
                continue
            max_position = max(max_position, position)

    if grid_order:
        lap0 = {"lap": 0}
        for idx, (driver_name, _) in enumerate(grid_order, start=1):
            lap0[driver_name] = idx
        rows = [lap0, *rows]
        max_position = max(max_position, len(grid_order))

    lap1 = rows[1] if len(rows) > 1 and rows[0].get("lap") == 0 else (rows[0] if rows else {})
    started_drivers = [
        driver_name
        for driver_name, pos in sorted(
            ((k, v) for k, v in lap1.items() if k != "lap" and isinstance(v, int)),
            key=lambda item: (item[1], item[0]),
        )
    ]
    finish_order = [r["driver"] for r in sorted(session_rows or [], key=lambda x: int(x.get("position", 999) or 999)) if r.get("driver")]
    drivers_in_finish_order: list[str] = []
    seen: set[str] = set()
    for name in started_drivers + finish_order:
        if name in seen:
            continue
        seen.add(name)
        drivers_in_finish_order.append(name)

    completed_laps_by_driver: dict[str, int] = {}
    for driver_name, laps_by_no in (lap_times_by_driver or {}).items():
        canonical_name = resolve_canonical_driver_name(driver_name, session_driver_names) or driver_name
        if not canonical_name:
            continue
        completed_laps = max((int(lap_no) for lap_no in (laps_by_no or {}).keys()), default=0)
        completed_laps_by_driver[canonical_name] = max(
            completed_laps,
            int(completed_laps_by_driver.get(canonical_name, 0) or 0),
        )

    return {
        "season": season,
        "round": round_no,
        "race": round_payload.get("race"),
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
            if r.get("driver") and not (
                is_classified_finisher_status(r.get("status"))
                or (normalized_session == "sprint" and not str(r.get("status") or "").strip())
            )
        ],
        "completed_laps_by_driver": completed_laps_by_driver,
        "quality": {"positions_method": "reconstructed_from_lap_times"},
        "source": source,
    }
