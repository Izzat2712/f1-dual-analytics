from __future__ import annotations

import numpy as np


def to_float_or_none(value: object) -> float | None:
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    if not np.isfinite(parsed):
        return None
    return parsed


def normalize_drs_value(value: object, season: int) -> str:
    # https://openf1.org/docs/#car-data ? 8 indicates eligibility, not activation.
    if season >= 2026:
        return "unsupported"
    code = to_float_or_none(value) if not isinstance(value, bool) else None
    if code in (10, 12, 14):
        return "open"
    if code in (0, 1, 8):
        return "closed"
    return "unknown"


def _telemetry_channel(value: object, maximum: int, *, integer: bool = False) -> float | int | None:
    number = to_float_or_none(value)
    if isinstance(value, bool) or number is None or not 0 <= number <= maximum:
        return None
    if integer:
        return int(number) if number.is_integer() else None
    return number


def downsample_rows(rows: list[dict], max_points: int = 220) -> list[dict]:
    if len(rows) <= max_points:
        return rows
    keep_indices = np.linspace(0, len(rows) - 1, num=max_points, dtype=int)
    return [rows[int(i)] for i in keep_indices]


def normalize_car_samples(scoped: list[dict], season: int) -> list[dict]:
    rows = []
    for idx, row in enumerate(scoped):
        raw_drs = row.get("drs")
        state = normalize_drs_value(raw_drs, season)
        progress = round(100 * idx / max(len(scoped) - 1, 1), 2)
        gear = row.get("n_gear")
        rows.append({
            "sample": idx + 1,
            "sample_progress_pct": progress,
            "distance_pct": progress,
            "speed": _telemetry_channel(row.get("speed"), 400),
            "gear": _telemetry_channel(gear if gear is not None else row.get("gear"), 8, integer=True),
            "throttle": _telemetry_channel(row.get("throttle"), 100),
            "brake": _telemetry_channel(row.get("brake"), 100),
            "rpm": _telemetry_channel(row.get("rpm"), 20000, integer=True),
            "drs_raw": raw_drs,
            "drs_state": state,
            "drs": {"open": 1, "closed": 0}.get(state),
        })
    return rows


def metric_stats(samples: list[dict], key: str) -> dict:
    values = [float(item.get(key)) for item in samples if isinstance(item.get(key), (int, float))]
    if not values:
        return {"min": None, "max": None, "avg": None}
    return {
        "min": round(float(min(values)), 3),
        "max": round(float(max(values)), 3),
        "avg": round(float(np.mean(values)), 3),
    }
