"""Observed pace within the normalized strategy timeline. No tyre-life model."""

from collections import defaultdict
from datetime import timedelta
from math import isfinite
from statistics import linear_regression, median

from .eligibility import POLICY_VERSION
from .race_control import parse_timestamp, positive_number
from .race_pace import MIN_LAPS, lap_point, pace_summary, select_laps


def lap_window(row):
    start = parse_timestamp(row.get("start_utc"))
    if not start:
        return None
    end = parse_timestamp(row.get("end_utc"))
    if not row.get("end_utc") and (row.get("lap_us") or 0) > 0:
        try:
            end = start + timedelta(microseconds=row["lap_us"])
        except OverflowError:
            return None
    return (start, end) if end and start < end else None


def _range(values):
    values = [v for v in values if v is not None]
    return [min(values), max(values)] if values else None


def _trend(points):
    ages = [p["tyre_age_laps"] for p in points]
    absolute = ages and None not in ages and all(b > a for a, b in zip(ages, ages[1:]))
    axis = "tyre_age_laps" if absolute else "stint_lap"
    x = [p[axis] for p in points]
    span = _range(x)
    sparse = bool(span and span[1] - span[0] + 1 > len(set(x)))
    result = {"axis": axis, "samples": len(x), "range": span, "sparse": sparse,
              "minimum_sample_only": len(x) == MIN_LAPS,
              "slope_s_per_lap": None, "first_fitted_s": None}
    if len(set(x)) >= MIN_LAPS:
        slope, intercept = linear_regression(x, [p["lap_time_s"] for p in points])
        result.update(slope_s_per_lap=round(slope, 9), first_fitted_s=round(intercept + slope * span[0], 6))
    return result


def _age(value):
    if isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return number if isfinite(number) and number >= 0 else None


def _identity(stint, context):
    start, end = stint["start_lap"], stint["end_lap"]
    raw = context.get("starts", {}).get(start, {})
    if raw:
        first = positive_number(raw.get("lap_start"))
        last = positive_number(raw.get("lap_end"))
        age = _age(raw.get("tyre_age_at_start"))
        recorded = (first, last) == (start, end)
        return {"boundary_source": "recorded" if recorded else "derived", "observed_stint": True,
                "recorded_start_lap": first,
                "recorded_end_lap": last, "start_age_laps": age,
                "fresh": age == 0 if age is not None else None,
                "stint": positive_number(raw.get("stint_number"))}
    # Historical TyreLife describes the completed lap. Keep derived ages separate.
    first = _age(stint.get("first_age_laps"))
    return {"boundary_source": "derived", "recorded_start_lap": None, "recorded_end_lap": None,
            "observed_stint": "first_age_laps" in stint,
            "start_age_laps": first - 1 if first is not None and first >= 1 else None,
            "fresh": stint.get("fresh"), "stint": stint["stint_index"] if "first_age_laps" in stint else None}


def _overlaps(start, end, left, right):
    # An unpaired deployment establishes only the instant it was reported.
    if not left:
        return False
    return left < end and start < right if right else start <= left < end


def _observation(row, stint, identity, context, intervals):
    offset = row["lap"] - (identity["recorded_start_lap"] or stint["start_lap"])
    age = identity["start_age_laps"]
    age = age + offset if age is not None else None
    if "first_age_laps" in stint:
        observed = _age(row.get("tyre_age_laps"))
        age = observed - 1 if observed is not None and observed >= 1 else None
    point = {**row, "stint_lap": offset + 1, "tyre_age_laps": age,
             "compound": stint["compound"], "stint": identity["stint"]}
    if row["lap"] in context.get("pit_in", ()):
        point["pit_in"] = True
    window = lap_window(row)
    if window:
        start, end = window
        point.update(start_utc=start.isoformat(), end_utc=end.isoformat())
        for event, left, right in intervals:
            if _overlaps(start, end, left, right):
                point.setdefault("interruption_ids", []).append(event["start_event_id"])
                point["track_status"] = sorted(set(point.get("track_status") or []) | {event["kind"]})
    else:
        point.pop("start_utc", None)
        point.pop("end_utc", None)
    return point


def _stint(stint, context, rows, intervals, policy, conditions, needs_selection):
    identity = _identity(stint, context)
    observations = [_observation(r, stint, identity, context, intervals) for r in rows
                    if stint["start_lap"] <= r["lap"] <= stint["end_lap"]]
    result = select_laps(observations, policy, conditions, needs_selection)
    points, times = [], []
    for row, decision in zip(observations, result["decisions"]):
        point = lap_point(row, decision)
        for key in ("stint_lap", "tyre_age_laps", "start_utc", "end_utc", "interruption_ids"):
            if key in row:
                point[key] = row[key]
        points.append(point)
        if decision["included"]:
            times.append(row["lap_us"])
    included = [p for p in points if p["included"]]
    # A gap in lap timing can still be bracketed by two observed stint windows.
    windows = [w for r in observations if (w := lap_window(r))]
    interruptions = []
    if windows:
        start = min(w[0] for w in windows)
        end = max(w[1] for w in windows)
        interruptions = [i["start_event_id"] for i, left, right in intervals if _overlaps(start, end, left, right)]
    return {
        **{k: stint[k] for k in ("stint_index", "start_lap", "end_lap", "compound", "laps_count")},
        **identity, **{k: result[k] for k in ("status", "available", "included", "excluded")},
        "diagnostics": {k: result[k] for k in ("coverage", "uncertainty_counts", "quality_warnings")},
        "summary": pace_summary(times), "trend": _trend(included if identity["observed_stint"] else []), "laps": points,
        "interruption_ids": interruptions,
    }


def _compound(compound, group):
    stints = [s for _, s in group]
    laps = [p for s in stints for p in s["laps"] if p["included"]]
    slopes = defaultdict(list)
    for stint in stints:
        trend = stint["trend"]
        if trend["slope_s_per_lap"] is not None:
            slopes[trend["axis"]].append(trend["slope_s_per_lap"])
    return {
        "compound": compound, "stints": len(stints),
        "drivers": len({driver for driver, s in group if s["included"]}),
        "included": len(laps), "median_pace_s": median(p["lap_time_s"] for p in laps) if laps else None,
        "length_range": _range(s["laps_count"] for s in stints),
        "age_range": _range(p["tyre_age_laps"] for p in laps),
        "trends": {axis: {"stints": len(values), "median_s_per_lap": median(values)}
                   for axis, values in slopes.items()},
    }


def analyze_performance(strategy, evidence, entries, control, policy, conditions):
    intervals = [(i, parse_timestamp(i["start_timestamp"]), parse_timestamp(i["end_timestamp"]))
                 for i in control["interruptions"]]
    needs_selection = policy == "clean_stint" and not conditions and {"wet", "dry"}.issubset(
        r.get("conditions") for entry in entries.values() for r in entry["laps"])
    drivers, groups = [], defaultdict(list)
    for driver in strategy["drivers"]:
        name = driver["driver"]
        context = evidence.get(name, {})
        entry = entries.get(name, {})
        rows = entry.get("laps", [])
        if any(entry.get(k) != context.get(k) for k in ("driver_number", "session_key")):
            rows = []
        stints = [_stint(s, context, rows, intervals, policy, conditions, needs_selection)
                  for s in driver["stints"]]
        pit_in = set(context.get("pit_in", driver.get("pit_in_laps", [])))
        pit_in.update(r["lap"] for r in rows if r.get("pit_in"))
        drivers.append({"driver": name, "stints": stints, "pit_in_laps": sorted(pit_in),
                        "pit_out_laps": [r["lap"] for r in rows if r.get("pit_out")]})
        for stint in stints:
            if stint["observed_stint"]:
                groups[stint["compound"]].append((name, stint))
    stints = [s for d in drivers for s in d["stints"]]
    totals = {k: sum(s[k] for s in stints) for k in ("available", "included", "excluded")}
    limitations = ["Observed pace includes fuel, traffic, weather, track and driver effects."]
    if needs_selection:
        limitations.append("Select dry or wet conditions.")
    elif not totals["included"]:
        limitations.append("No laps meet the selected criteria.")
    if any("unknown_track_status" in s["diagnostics"]["uncertainty_counts"] for s in stints):
        limitations.append("Track conditions could not be fully verified.")
    return {
        "policy": policy, "policy_version": POLICY_VERSION, "conditions": conditions, **totals,
        "minimum_trend_laps": MIN_LAPS, "drivers": drivers,
        "condition_selection_required": needs_selection,
        "compounds": [_compound(c, group) for c, group in groups.items()],
        "race_control": {"availability": control["availability"], "source": control.get("source"),
                         "interruptions": control["interruptions"]},
        "availability": {
            "pace": bool(totals["included"]), "compounds": any(c != "UNKNOWN" for c in groups),
            "age": any(p["tyre_age_laps"] is not None for s in stints for p in s["laps"]),
            "windows": any("start_utc" in p for s in stints for p in s["laps"]),
            "trends": any(s["trend"]["slope_s_per_lap"] is not None for s in stints),
            "interruptions": any(s["interruption_ids"] for s in stints),
        },
        "limitations": limitations,
    }
