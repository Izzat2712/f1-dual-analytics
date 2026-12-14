"""Selected-lap summaries. Only the channels representation adds these windows."""

from bisect import bisect_left, bisect_right
from collections import Counter
from datetime import timedelta
from operator import itemgetter

from .telemetry import _increment, to_float_or_none
from .telemetry_channels import _exposure, _runs, channel_analysis

ROUNDING_S = .003
TIME = itemgetter("elapsed_s")
DISTANCE = "estimated_distance_m"


def _positive(value):
    number = None if isinstance(value, bool) else to_float_or_none(value)
    return number if number and number > 0 else None


def _marker(trace, t):
    rows = trace.get("samples", [])
    i = bisect_left(rows, t, key=TIME)
    distance = None
    if i < len(rows) and TIME(rows[i]) == t:
        distance = rows[i][DISTANCE]
    elif 0 < i < len(rows) and rows[i][DISTANCE] is not None:
        left = rows[i - 1]
        distance = left[DISTANCE] + _increment(left, rows[i], TIME(left), t)
    return {"elapsed_s": t, "utc": (trace["start"] + timedelta(seconds=t)).isoformat(),
            DISTANCE: distance}


def sector_timing(trace):
    splits = [_positive(v) for v in trace.get("sectors", (None,) * 3)]
    lap = trace.get("recorded_lap_s")
    known = sum(v for v in splits if v is not None)
    total = round(known, 6) if all(splits) else None
    consistent = round(abs(total - lap), 6) <= ROUNDING_S if total and lap else None
    items = [{"duration_s": v, "start": None, "end": None, "metrics": None} for v in splits]
    timing = {"source": "openf1_laps", "approximate_origin": True, "sum_s": total,
              "consistent": consistent, "tolerance_s": ROUNDING_S, "sectors": items}
    if not trace.get("start") or trace["timing_conflict"] or consistent is False:
        return timing
    limit = (trace["end"] - trace["start"]).total_seconds()
    if not total and known >= limit:
        return timing
    start = _marker(trace, 0)
    for i, item in enumerate(items):
        if not item["duration_s"]:
            break
        end = round(TIME(start) + item["duration_s"], 6)
        if end <= TIME(start) or (i < 2 and end >= limit):
            break
        if end > limit:
            if i != 2 or not consistent or trace["window_source"] != "lap_duration":
                break
            end = limit
        item.update(start=start, end=_marker(trace, end))
        start = item["end"]
    return timing


def _metrics(rows, intervals, start, end):
    # Half-open native extrema exclude synthetic boundary readings.
    first = bisect_left(rows, start, key=TIME)
    last = bisect_left(rows, end, key=TIME)
    speeds = [row["speed"] for row in rows[first:last] if row["speed"] is not None]
    result = {}
    for key, spans in intervals.items():
        covered = area = 0.
        states = Counter()
        i = bisect_right(spans, start, key=itemgetter(1))
        while i < len(spans) and spans[i][0] < end:
            a, b, x, y = spans[i]
            lo, hi = max(start, a), min(end, b)
            dt = hi - lo
            covered += dt
            if key == "speed":
                area += dt * (x + (y - x) * ((lo + hi) / 2 - a) / (b - a))
            else:
                states[_exposure(key, x)] += dt
            i += 1
        if key == "speed":
            result[key] = {"valid_s": round(covered, 6), "min": min(speeds, default=None),
                           "max": max(speeds, default=None),
                           "mean": round(area / covered, 6) if covered else None}
        else:
            result[key] = {state: round(seconds, 6) for state, seconds in states.items()} or None
    return result


def window_analysis(trace):
    intervals = {"speed": []}
    result = channel_analysis(trace, intervals=intervals)
    timing = result["sector_timing"] = sector_timing(trace)
    if not trace.get("samples"):
        return result
    duration = result["window_s"]
    rows = trace["samples"]
    intervals["speed"] = [(TIME(a), TIME(b), a["speed"], b["speed"])
                          for run, _, _ in _runs(trace, "speed", duration)
                          for a, b in zip(run, run[1:])]
    for item in timing["sectors"]:
        if item["end"]:
            item["metrics"] = _metrics(rows, intervals, TIME(item["start"]), TIME(item["end"]))
    for key in ("brake", "throttle", "gear"):
        for event in result["channels"][key]["events"]:
            start = max(0, round(TIME(event.get("start", event)) - 1, 6))
            end = min(duration, round(TIME(event.get("end", event)) + 1, 6))
            event["window"] = {"start_s": start, "end_s": end,
                               "metrics": _metrics(rows, intervals, start, end)}
    return result
