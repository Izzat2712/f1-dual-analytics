from __future__ import annotations

from itertools import groupby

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


# About two nominal OpenF1 sampling intervals, including modest timing jitter.
MAX_GAP_S = 0.6
CHANNELS = ("speed", "throttle", "brake", "rpm", "gear", "drs")


def _merge_timestamp(group):
    """Preserve agreeing channels. Never choose between conflicting readings."""
    row = group[0].copy()
    conflict = False
    for key in (*CHANNELS, "drs_raw"):
        if any(other[key] != row[key] for other in group[1:]):
            row[key] = None
            conflict = True
    if row["drs_raw"] is None and row["drs_state"] != "unsupported":
        row.update(drs=None, drs_state="unknown")
    if row["brake"] not in (0, 100):
        row["brake"] = None
    return row, conflict


def _increment(left, right, start, end):
    """Integrate only the bracketed portion of one native speed interval."""
    dt = right["elapsed_s"] - left["elapsed_s"]
    a, b = left["speed"], right["speed"]
    if a is None or b is None or not 0 < round(dt, 6) <= MAX_GAP_S:
        return None
    if start != left["elapsed_s"] or end != right["elapsed_s"]:
        slope = (b - a) / dt
        a += slope * (start - left["elapsed_s"])
        b += slope * (end - right["elapsed_s"])
    return ((a + b) / 7.2) * (end - start)


def analytical_provenance(drs_supported):
    return {"channels": "openf1_car_data", "brake": "application_0_100",
            "drs": "interpreted" if drs_supported else "unsupported",
            "distance": "speed_trapezoidal", "elapsed": "provider_lap_start"}


def analytical_trace(native, window, *, include_context=False):
    """Project sorted normalized observations without mutating cached or legacy rows."""
    start, end = window["start"], window["end"]
    duration = (end - start).total_seconds()
    before = after = None
    samples = []
    duplicates = conflicts = 0
    for ts, items in groupby(native, key=lambda item: item[0]):
        group = [row for _, row in items]
        row, conflict = _merge_timestamp(group)
        row.update(utc=ts.isoformat(), elapsed_s=(ts - start).total_seconds())
        if ts < start:
            before = row
        elif ts >= end:
            after = row
            break
        else:
            duplicates += len(group) - 1
            conflicts += int(conflict)
            samples.append(row)

    first, last = samples[0], samples[-1]
    origin = None
    if first["elapsed_s"] == 0 and first["speed"] is not None:
        origin = 0.0
    elif before and first["elapsed_s"] > 0:
        origin = _increment(before, first, 0, first["elapsed_s"])
    tail = _increment(last, after, last["elapsed_s"], duration) if after else None
    distance = None if window["pit"] else origin
    segments, gaps = [], []
    previous = None
    for i, row in enumerate(samples):
        row.pop("distance_pct")
        row.update(sample=i + 1, sample_progress_pct=round(100 * i / max(1, len(samples) - 1), 4),
                   break_before=False, segment=None, segment_distance_m=None)
        if previous is not None:
            t0, t1 = previous["elapsed_s"], row["elapsed_s"]
            row["break_before"] = round(t1 - t0, 6) > MAX_GAP_S
            ds = _increment(previous, row, t0, t1)
            if ds is None:
                gaps.append({"from_s": t0, "to_s": t1,
                             "reason": "time_gap" if row["break_before"] else "missing_speed"})
                distance = None
            else:
                if previous["segment"] is None:
                    previous.update(segment=len(segments), segment_distance_m=0.0)
                    segments.append({"first": i - 1, "last": i})
                segments[-1]["last"] = i
                row.update(segment=previous["segment"], segment_distance_m=previous["segment_distance_m"] + ds)
                if distance is not None:
                    distance += ds
        row["estimated_distance_m"] = distance
        previous = row

    timed = [r["estimated_distance_m"] for r in samples if r["estimated_distance_m"] is not None]
    counts = {key: sum(row[key] is not None for row in samples) for key in CHANNELS}
    complete = distance is not None and tail is not None and not window["timing_conflict"]
    return {
        **({"_context": (before, after)} if include_context else {}),
        "samples": samples,
        "stats": {key: metric_stats(samples, key) for key in CHANNELS},
        "coordinates": {
            "elapsed_s": len(samples) > 1,
            "sample_progress_pct": True,
            "estimated_distance_m": bool(timed and timed[-1] > timed[0]),
        },
        "coverage": {
            "channel_counts": counts, "timestamp_count": len(samples),
            "first_s": first["elapsed_s"], "last_s": last["elapsed_s"],
            "duplicates": duplicates, "conflicts": conflicts, "max_gap_s": MAX_GAP_S,
            "segments": segments, "distance_gaps": gaps, "complete": complete,
            "estimated_lap_distance_m": distance + tail if complete else None,
            "start_supported": origin is not None, "end_supported": tail is not None,
            "pit": window["pit"], "timing_conflict": window["timing_conflict"],
        },
        "boundaries": {"start_utc": start.isoformat(), "end_utc": end.isoformat(),
                       "approximate": True, "end_source": window["window_source"]},
        "provenance": analytical_provenance(first["drs_state"] != "unsupported"),
    }
