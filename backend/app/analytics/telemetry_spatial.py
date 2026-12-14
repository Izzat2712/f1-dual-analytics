"""Selected-lap OpenF1 positions in the provider frame, indexed by UTC offsets."""

from bisect import bisect_left
from datetime import timedelta
from itertools import groupby
from math import fsum, isfinite

from .telemetry import CHANNELS, MAX_GAP_S, _increment
from .telemetry_channels import channel_analysis
from .telemetry_windows import ROUNDING_S

# Independent of speed integration. Provisional pending held-out location checks.
SPATIAL_GAP_S = 0.6
STEPPED = ("brake", "gear", "drs")
DISTANCE = "estimated_distance_m"


def _number(value):
    if type(value) not in (int, float):
        return None
    try:
        return value if isfinite(value) else None
    except OverflowError:
        return None


def normalize_locations(scoped):
    """Keep invalid fixes as barriers, including disagreements at a single UTC."""
    scoped.sort(key=lambda item: item[0])
    fixes = {}
    duplicates = conflicts = invalid = 0
    for t, group in groupby(scoped, key=lambda item: item[0]):
        rows = [row for _, row in group]
        duplicates += len(rows) - 1
        axes = [{_number(row.get(key)) for row in rows} for key in "xyz"]
        conflicts += int(any(len(values) > 1 for values in axes))
        x, y, z = (values.pop() if len(values) == 1 else None for values in axes)
        if x is None or y is None:
            invalid += 1
            fixes[t] = None
        else:
            fixes[t] = (x, y, z)
    if len(fixes) == invalid:
        return None
    return {"fixes": fixes, "duplicates": duplicates, "conflicts": conflicts, "invalid": invalid}


def _bracket(times, t, limit):
    index = bisect_left(times, t)
    if index < len(times) and times[index] == t:
        return t, t, 0
    if 0 < index < len(times):
        a, b = times[index-1], times[index]
        if round(b - a, 6) <= limit:
            return a, b, (t - a) / (b - a)
    return None


def _linear(a, b, fraction):
    if a is None or b is None:
        return None
    if a == b:
        return a
    return a * (1 - fraction) + b * fraction


def _position(times, fixes, t):
    bracket = _bracket(times, t, SPATIAL_GAP_S)
    if bracket:
        a, b, fraction = bracket
        if fixes[a] and fixes[b]:
            if a == b:
                return dict(zip("xyz", fixes[a]), status="native")
            xyz = [_linear(x, y, fraction) for x, y in zip(fixes[a], fixes[b])]
            return dict(zip("xyz", xyz), status="interpolated")
    return {"status": "unavailable", "x": None, "y": None, "z": None}


def _readings(times, cars, t):
    bracket = _bracket(times, t, MAX_GAP_S)
    if not bracket:
        return dict.fromkeys((*CHANNELS, DISTANCE)) | {"car_status": "unavailable"}
    a, b, fraction = bracket
    left, right = cars[a], cars[b]
    if a == b:
        return {k: left[k] for k in (*CHANNELS, DISTANCE)} | {"car_status": "native"}
    values = {}
    for key in CHANNELS:
        x, y = left[key], right[key]
        if key in STEPPED:
            values[key] = x if y is not None else None
        else:
            values[key] = _linear(x, y, fraction)
    distance = left[DISTANCE]
    if distance is not None and right[DISTANCE] is not None:
        distance += _increment(left, right, a, t)
    else:
        distance = None
    return {**values, DISTANCE: distance, "car_status": "interpolated"}


def _sectors(trace):
    if trace.get("timing_conflict") or not trace.get("recorded_lap_s"):
        return []
    sectors = [_number(value) for value in trace["sectors"]]
    if not all(s and s > 0 for s in sectors):
        return []
    # Allow millisecond rounding of the recorded split times.
    if round(abs(sum(sectors) - trace["recorded_lap_s"]), 6) > ROUNDING_S:
        return []
    return [round(sum(sectors[:i]), 6) for i in (1, 2)]


def _timeline(cars, fixes, position, utc):
    # Every native timestamp is present, including invalid rows. No intervening
    # missing fix or missing channel can disappear between adjacent samples.
    car_times = list(cars)
    samples = []
    joint = 0.0
    previous = None
    for t in sorted(fixes.keys() | cars.keys()):
        pos = position(t)
        readings = _readings(car_times, cars, t)
        dt = round(t - previous["elapsed_s"], 6) if previous else 0
        connected = bool(previous and previous["position"]["x"] is not None
                         and pos["x"] is not None and dt <= SPATIAL_GAP_S)
        if (connected and dt <= MAX_GAP_S and previous["car_status"] != "unavailable"
                and readings["car_status"] != "unavailable"):
            joint += dt
        previous = {"utc": utc(t), "elapsed_s": t, "position": pos,
                    "break_before": not connected, **readings}
        samples.append(previous)
    return samples, round(joint, 6)


def spatial_analysis(trace, *, disabled=False):
    spatial = trace.get("locations")
    fixes = spatial["fixes"] if spatial else {}
    times = list(fixes)
    cars = {row["elapsed_s"]: row for row in trace.get("samples", [])}
    start, end = trace.get("start"), trace.get("end")
    duration = (end - start).total_seconds() if start else None
    analysis = channel_analysis(trace)
    lap = analysis["lap"]
    if start:
        lap["boundaries"] = {"start_utc": start.isoformat(), "end_utc": end.isoformat(),
                             "approximate": True, "end_source": trace["window_source"],
                             "timing_conflict": trace["timing_conflict"]}

    def utc(t):
        return (start + timedelta(seconds=t)).isoformat()

    def position(t):
        return _position(times, fixes, t)

    events = {}
    for channel, data in analysis["channels"].items():
        events[channel] = data.get("events", [])
        for event in events[channel]:
            points = (event["start"], event["end"]) if "start" in event else (event,)
            for point in points:
                point["position"] = position(point["elapsed_s"])
    sectors = [{"after_sector": i, "source": "timing_derived", "utc": utc(t),
                "elapsed_s": t, "position": position(t)}
               for i, t in enumerate(_sectors(trace), 1) if 0 < t < duration]

    samples, joint = _timeline(cars, fixes, position, utc)
    valid = [t for t in times if fixes[t]]
    bounds = coverage = None
    if valid:
        supported = fsum(b - a for a, b in zip(times, times[1:])
                         if fixes[a] and fixes[b] and round(b - a, 6) <= SPATIAL_GAP_S)
        xs, ys, _ = zip(*(fixes[t] for t in valid))
        bounds = {"min_x": min(xs), "max_x": max(xs), "min_y": min(ys), "max_y": max(ys)}
        coverage = {"native_count": len(valid), "first_s": valid[0], "last_s": valid[-1],
                    "supported_s": round(supported, 6), "coverage_pct": 100 * supported / duration,
                    "joint_time_s": joint}
    reason = None
    if disabled:
        reason = "spatial_disabled"
    elif not start:
        reason = "selection_unavailable"
    elif not spatial:
        reason = "location_unavailable"
    return {
        "lap": lap, "meeting_key": trace.get("meeting_key"), "window_s": duration,
        "available": bool(valid), "reason": reason, "source": "openf1" if valid else "unavailable",
        "axis": "elapsed_s", "coordinates": {"frame": "openf1_native_xyz", "units": "unspecified",
                                             "spatial_gap_s": SPATIAL_GAP_S, "car_gap_s": MAX_GAP_S},
        "bounds": bounds, "samples": samples, "coverage": coverage, "events": events, "sectors": sectors,
        "provenance": {"position": "openf1_location", "elapsed": "provider_lap_start",
                       "stepped": STEPPED, "distance": "speed_trapezoidal"},
        "limitations": ["Approximate recorded positions. Scale and orientation are unknown.",
                        "Time links and sector estimates do not verify physical locations or driving lines."],
        "diagnostics": {"car": analysis["diagnostics"],
                        "location": {k: v for k, v in spatial.items() if k != "fixes"} if spatial else None},
    }
