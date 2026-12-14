from __future__ import annotations

import numpy as np

from ..analytics.timing import (
    format_lap_time,
    is_classified_finisher_status,
    is_non_starter_status,
)


def _normalize_compound_label(value: object) -> str:
    compound = str(value or "").strip().upper()
    if compound in {"", "UNKNOWN", "NONE", "NULL", "N/A", "NA"}:
        return "UNKNOWN"
    return compound


def _compute_stint_metrics(
    stint_index: int,
    compound: str,
    start_lap: int,
    end_lap: int,
    lap_times_by_lap: dict[int, float],
) -> dict:
    covered_laps = list(range(start_lap, end_lap + 1))
    timed_laps = [lap for lap in covered_laps if lap in lap_times_by_lap]
    measured_times = [lap_times_by_lap[lap] for lap in timed_laps]
    fastest = min(measured_times) if measured_times else None
    slowest = max(measured_times) if measured_times else None
    avg = float(np.mean(measured_times)) if measured_times else None
    consistency = float(np.std(measured_times)) if measured_times else None

    trend = None
    if len(measured_times) >= 2:
        x = np.array(timed_laps, dtype=float)
        y = np.array(measured_times, dtype=float)
        x_mean = float(np.mean(x))
        y_mean = float(np.mean(y))
        denom = float(np.sum((x - x_mean) ** 2))
        if denom > 0:
            trend = round(float(np.sum((x - x_mean) * (y - y_mean)) / denom), 4)

    return {
        "stint_index": stint_index,
        "compound": compound,
        "compound_source": "openf1" if compound != "UNKNOWN" else "unknown",
        "start_lap": start_lap,
        "end_lap": end_lap,
        "laps_count": len(covered_laps),
        "laps_timed": len(measured_times),
        "fastest_lap_s": round(float(fastest), 3) if fastest is not None else None,
        "slowest_lap_s": round(float(slowest), 3) if slowest is not None else None,
        "avg_lap_s": round(float(avg), 3) if avg is not None else None,
        "consistency_s": round(float(consistency), 3) if consistency is not None else None,
        "pace_trend_s_per_lap": trend,
        "degradation_s_per_lap": trend,
        "fastest_lap": format_lap_time(fastest),
        "slowest_lap": format_lap_time(slowest),
        "avg_lap": format_lap_time(avg),
    }


def safe_position(value: object) -> int:
    try:
        return int(value or 999)
    except (TypeError, ValueError):
        return 999


def build_driver_strategy(
    result: dict,
    team: str | None,
    total_laps: int,
    official_completed_laps: int,
    lap_times: dict[int, float],
    raw_stints_all: list[dict],
    boundary_source: list[int],
    *, evidence: dict | None = None,
) -> dict | None:
    driver = {
        "driver": result.get("driver"),
        "team": result.get("team") or team,
        "position": safe_position(result.get("position")),
        "status": result.get("status"),
    }
    raw_stints = raw_stints_all

    # OpenF1 can emit duplicate micro-stints for the same lap_start.
    # Keep the most meaningful one (largest lap_end, then latest stint_number).
    by_start_lap: dict[int, dict] = {}
    for stint in raw_stints:
        raw_start = stint.get("lap_start")
        raw_end = stint.get("lap_end")
        try:
            start_lap_key = int(raw_start) if raw_start is not None else 0
        except (TypeError, ValueError):
            start_lap_key = 0
        if start_lap_key <= 0:
            continue
        try:
            end_lap_key = int(raw_end) if raw_end is not None else 0
        except (TypeError, ValueError):
            end_lap_key = 0
        current = by_start_lap.get(start_lap_key)
        if current is None:
            by_start_lap[start_lap_key] = stint
            continue
        try:
            curr_end = int(current.get("lap_end", 0) or 0)
        except (TypeError, ValueError):
            curr_end = 0
        try:
            curr_idx = int(current.get("stint_number", 0) or 0)
        except (TypeError, ValueError):
            curr_idx = 0
        try:
            next_idx = int(stint.get("stint_number", 0) or 0)
        except (TypeError, ValueError):
            next_idx = 0
        if (end_lap_key, next_idx) >= (curr_end, curr_idx):
            by_start_lap[start_lap_key] = stint
    raw_stints = sorted(
        by_start_lap.values(),
        key=lambda item: (
            int(item.get("lap_start", 999) or 999),
            int(item.get("stint_number", 999) or 999),
        ),
    )

    # Retain the exact record selected for each normalized segment (including clipped bounds).
    selected = {}
    if evidence is not None:
        evidence.update(starts=selected, pit_in=boundary_source)

    is_dnf = not is_classified_finisher_status(result.get("status"))
    non_starter = is_non_starter_status(result.get("status"))
    max_lap_from_times = max(lap_times.keys(), default=0)
    max_lap_from_stints = 0
    for stint in raw_stints:
        try:
            lap_end = int(stint.get("lap_end", 0) or 0)
        except (TypeError, ValueError):
            lap_end = 0
        max_lap_from_stints = max(max_lap_from_stints, lap_end)

    if is_dnf:
        if official_completed_laps > 0:
            driver_limit = min(official_completed_laps, total_laps)
        else:
            driver_limit = max(max_lap_from_times, max_lap_from_stints)
            if driver_limit > 0:
                driver_limit = min(driver_limit, total_laps)
    else:
        driver_limit = total_laps if total_laps > 0 else max(max_lap_from_times, max_lap_from_stints)

    if non_starter:
        return {**driver, "completed_laps": 0, "stints": []}

    participated = not non_starter and (
        official_completed_laps > 0 or max_lap_from_times > 0 or max_lap_from_stints > 0 or bool(raw_stints_all)
    )
    if not participated:
        return None
    early_dnf = is_dnf and not non_starter and driver_limit <= 1

    stints = []
    if early_dnf:
        if 1 in by_start_lap:
            selected[1] = by_start_lap[1]
        start_compound = _normalize_compound_label(by_start_lap.get(1, {}).get("compound"))
        stints = [_compute_stint_metrics(1, start_compound, 1, 1, lap_times)]

    cursor = 1
    normalized_ranges: list[tuple[int, str, int, int]] = []
    if not early_dnf:
        # Retain recorded stint ranges. Pit stops alone can only supply boundaries.

        pit_boundaries = sorted(
            lap for lap in (boundary_source or [])
            if lap > 0 and (driver_limit <= 0 or lap < driver_limit)
        )
        if pit_boundaries and driver_limit > 0 and not raw_stints:
            start_lap = 1
            stint_idx = 1
            segments: list[tuple[int, int, int]] = []
            for pit_lap in pit_boundaries:
                end_lap = min(pit_lap, driver_limit)
                if end_lap >= start_lap:
                    segments.append((stint_idx, start_lap, end_lap))
                    stint_idx += 1
                start_lap = pit_lap + 1
                if start_lap > driver_limit:
                    break
            if start_lap <= driver_limit:
                segments.append((stint_idx, start_lap, driver_limit))

            for stint_idx, seg_start, seg_end in segments:
                normalized_ranges.append((stint_idx, "UNKNOWN", seg_start, seg_end))
        else:
            for stint in raw_stints:
                try:
                    stint_index = int(stint.get("stint_number", len(stints) + 1))
                except (TypeError, ValueError):
                    stint_index = len(stints) + 1
                raw_start = stint.get("lap_start")
                raw_end = stint.get("lap_end")
                start_lap: int | None
                end_lap: int | None
                try:
                    start_lap = int(raw_start) if raw_start is not None else None
                except (TypeError, ValueError):
                    start_lap = None
                try:
                    end_lap = int(raw_end) if raw_end is not None else None
                except (TypeError, ValueError):
                    end_lap = None

                if start_lap is None and end_lap is None:
                    if is_dnf and driver_limit <= 0:
                        continue
                    start_lap = cursor
                    end_lap = driver_limit if driver_limit > 0 else total_laps
                elif start_lap is None:
                    start_lap = cursor
                elif end_lap is None:
                    end_lap = start_lap

                if start_lap <= 0 and end_lap <= 0:
                    continue
                if start_lap <= 0:
                    start_lap = cursor
                if end_lap <= 0:
                    end_lap = start_lap
                if driver_limit > 0 and start_lap > driver_limit:
                    break
                if start_lap < cursor:
                    start_lap = cursor
                if driver_limit > 0:
                    end_lap = min(end_lap, driver_limit)
                if end_lap < start_lap:
                    continue

                if start_lap > cursor:
                    gap_end = start_lap - 1
                    normalized_ranges.append(
                        (
                            len(normalized_ranges) + 1,
                            "UNKNOWN",
                            cursor,
                            gap_end,
                        )
                    )
                compound = _normalize_compound_label(stint.get("compound"))
                selected[start_lap] = stint
                normalized_ranges.append((stint_index, compound, start_lap, end_lap))
                cursor = end_lap + 1

            if cursor <= driver_limit:
                normalized_ranges.append((len(normalized_ranges) + 1, "UNKNOWN", cursor, driver_limit))

    for idx, compound, start_lap, end_lap in normalized_ranges:
        stints.append(_compute_stint_metrics(idx, compound, start_lap, end_lap, lap_times))

    if not stints and driver_limit > 0:
        stints = [
            _compute_stint_metrics(
                stint_index=1,
                compound="UNKNOWN",
                start_lap=1,
                end_lap=driver_limit,
                lap_times_by_lap=lap_times,
            )
        ]
    return {
        **driver,
        "completed_laps": driver_limit if is_dnf else total_laps,
        "stints": stints,
    }
