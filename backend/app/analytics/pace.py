from __future__ import annotations

import numpy as np

from ..analytics.timing import format_lap_time


def _mean_or_none(values: list[float]) -> float | None:
    if not values:
        return None
    return float(np.mean(values))


def _iqr(values: list[float]) -> float | None:
    if len(values) < 2:
        return None
    arr = np.array(values, dtype=float)
    q1 = float(np.percentile(arr, 25))
    q3 = float(np.percentile(arr, 75))
    return q3 - q1


def compute_pace_stats(lap_times: list[float], *, precision: int = 3) -> dict:
    clean = [float(v) for v in lap_times if np.isfinite(v) and v > 0]
    if not clean:
        return {
            "laps_count": 0,
            "median_pace_s": None,
            "fastest_lap_s": None,
            "slowest_lap_s": None,
            "consistency_iqr_s": None,
            "pace_spread_s": None,
            "median_pace": None,
            "fastest_lap": None,
            "slowest_lap": None,
        }
    median = float(np.median(clean))
    fastest = min(clean)
    slowest = max(clean)
    iqr = _iqr(clean)
    spread = slowest - fastest
    return {
        "laps_count": len(clean),
        "median_pace_s": round(median, precision),
        "fastest_lap_s": round(fastest, precision),
        "slowest_lap_s": round(slowest, precision),
        "consistency_iqr_s": round(float(iqr), precision) if iqr is not None else None,
        "pace_spread_s": round(float(spread), precision),
        "median_pace": format_lap_time(median),
        "fastest_lap": format_lap_time(fastest),
        "slowest_lap": format_lap_time(slowest),
    }


def summarize_sector_samples(samples: list[dict]) -> dict:
    speeds: list[float] = []
    throttles: list[float] = []
    brakes: list[float] = []
    for item in samples:
        try:
            speed = float(item.get("speed"))
        except (TypeError, ValueError):
            speed = None
        try:
            throttle = float(item.get("throttle"))
        except (TypeError, ValueError):
            throttle = None
        try:
            brake = float(item.get("brake"))
        except (TypeError, ValueError):
            brake = None
        if speed is not None and np.isfinite(speed):
            speeds.append(speed)
        if throttle is not None and np.isfinite(throttle):
            throttles.append(throttle)
        if brake is not None and np.isfinite(brake):
            brakes.append(brake)
    return {
        "avg_speed_kph": round(float(_mean_or_none(speeds)), 2) if speeds else None,
        "avg_throttle_pct": round(float(_mean_or_none(throttles)), 2) if throttles else None,
        "avg_brake_pct": round(float(_mean_or_none(brakes)), 2) if brakes else None,
    }
