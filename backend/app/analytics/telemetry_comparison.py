"""Align only analytical projections from the same selected-session request."""

from bisect import bisect_left, bisect_right

from .telemetry import MAX_GAP_S, analytical_provenance

DISTANCE = "estimated_distance_m"
CONTINUOUS = ("elapsed_s", "speed", "throttle", "rpm")
STATES = ("gear", "brake", "drs_raw", "drs_state")
UNITS = {DISTANCE: "m", "elapsed_s": "s", "speed": "km/h", "throttle": "%",
         "rpm": "rev/min", "brake": "application_0_100", "gear": "number"}


def lap_profile(trace):
    profile = {k: trace.get(k) for k in (
        "driver", "team", "driver_number", "requested", "selected_lap", "recorded_lap_s",
        "session_key", "boundaries", "provenance",
    )}
    coverage = trace.get("coverage", {})
    profile["coverage"] = {k: coverage[k] for k in (
        "complete", "estimated_lap_distance_m", "start_supported", "end_supported",
        "timing_conflict", "timestamp_count", "channel_counts",
    ) if k in coverage}
    profile["pit_status"] = "excursion" if trace.get("pit") else "unverified"
    gaps = coverage.get("distance_gaps")
    profile["first_gap"] = gaps[0] if gaps else None
    return profile


def _problem(trace, season):
    if not trace.get("samples"):
        return "trace_unavailable"
    coverage = trace["coverage"]
    if coverage["pit"]:
        return "pit_excursion"
    if not coverage["start_supported"]:
        return "unsupported_origin"
    if coverage["timing_conflict"]:
        return "boundary_conflict"
    # These Stage 4.1 channel definitions have fixed units. No external traces or conversions.
    if trace["provenance"] != analytical_provenance(season < 2026) or coverage["max_gap_s"] != MAX_GAP_S:
        return "incompatible_trace"
    if not trace["coordinates"].get(DISTANCE):
        return "insufficient_distance"
    return None


def _prefix(trace):
    """Only the continuous lap-origin segment can carry cumulative distance."""
    rows = []
    for row in trace["samples"]:
        if row[DISTANCE] is None or row["speed"] is None or row["segment"] != 0 or row["break_before"]:
            break
        if rows:
            previous = rows[-1]
            dt = round(row["elapsed_s"] - previous["elapsed_s"], 6)
            if not 0 < dt <= MAX_GAP_S or row[DISTANCE] < previous[DISTANCE]:
                break
        rows.append(row)
    return rows


def _metres(row):
    # Coalesce floating-point noise from different integration grids.
    return round(row[DISTANCE], 9)


def _align(rows, grid, total, season):
    distances = [_metres(row) for row in rows]
    columns = {key: [] for key in ("utc", *CONTINUOUS, *STATES)}
    for distance in grid:
        i = bisect_left(distances, distance)
        right = rows[i]
        if distances[i] == distance:
            # Boundary brackets can also prove a stationary interval at either edge.
            stationary = (bisect_right(distances, distance) > i + 1
                          or (distance == 0 and right["elapsed_s"] > 0)
                          or (total is not None and distance == round(total, 9)))
            point = right
            if stationary:
                point = {"speed": 0 if right["speed"] == 0 else None, "drs_state": "unknown"}
        else:
            left = rows[i - 1]
            fraction = (distance - distances[i - 1]) / (distances[i] - distances[i - 1])
            point = {}
            for key in CONTINUOUS:
                a, b = left[key], right[key]
                if a is not None and b is not None:
                    point[key] = a + fraction * (b - a)
            for key in STATES:
                if right[key] is not None:
                    point[key] = left[key]
            if right["drs_state"] == "unknown":
                point["drs_state"] = "unknown"
        for key, values in columns.items():
            values.append(point.get(key))
    if season >= 2026:
        columns.pop("drs_raw")
        columns.pop("drs_state")
    return columns


def compare_traces(a, b, season):
    """Session kind, round, season and revision are fixed by the calling scope."""
    same = bool(a.get("session_key") and a["session_key"] == b.get("session_key"))
    problems = {"a": _problem(a, season), "b": _problem(b, season)}
    result = {
        "session_key": a["session_key"] if same else None,
        "a": lap_profile(a), "b": lap_profile(b), "available": False,
        "coordinate": DISTANCE, "units": UNITS, "overlap": None, "aligned": None,
        "recorded_delta_s": None, "diagnostics": problems,
        "limitations": [
            "Lap starts are approximate. Unreported pit visits are possible.",
            "Driving lines, sampling and integration drift can place equal estimated distances at different locations.",
            "The overlap ends at recorded sample coverage, not necessarily the finish line.",
        ],
    }
    if not same:
        return dict(result, reason="session_mismatch" if a.get("session_key") and b.get("session_key")
                    else "selection_unavailable")
    if a["recorded_lap_s"] and b["recorded_lap_s"]:
        result["recorded_delta_s"] = round(b["recorded_lap_s"] - a["recorded_lap_s"], 6)
    if problems["a"] or problems["b"]:
        return dict(result, reason=problems["a"] or problems["b"])

    left, right = _prefix(a), _prefix(b)
    if not left or not right:
        return dict(result, reason="insufficient_distance")
    start = max(_metres(left[0]), _metres(right[0]))
    end = min(_metres(left[-1]), _metres(right[-1]))
    if end <= start:
        return dict(result, reason="no_overlap")
    positions = {_metres(r) for rows in (left, right) for r in rows}
    grid = sorted(s for s in positions if start <= s <= end)
    aligned_a = _align(left, grid, a["coverage"]["estimated_lap_distance_m"], season)
    aligned_b = _align(right, grid, b["coverage"]["estimated_lap_distance_m"], season)
    delta = [round(y - x, 6) if x is not None and y is not None else None
             for x, y in zip(aligned_a["elapsed_s"], aligned_b["elapsed_s"])]
    result.update(available=True, reason=None,
                  overlap={"start_m": start, "end_m": end, "points": len(grid),
                           "delta_points": len(delta) - delta.count(None), "scope": "sample_overlap"},
                  aligned={DISTANCE: grid, "a": aligned_a, "b": aligned_b, "delta_s": delta})
    return result
