"""Independent recorded measurement points and policy-selected sector timing."""

from collections import Counter, defaultdict
from math import isfinite
from statistics import median

from .eligibility import POLICY_VERSION, evaluate_laps

SPEED_POINTS = ("st", "i1", "i2")
# Four independently millisecond-rounded times can differ by up to 4 x 0.5 ms.
ROUNDING_US = 2_000


def _valid(value):
    return type(value) in (int, float) and isfinite(value) and value > 0


def _speed_allowed(decision):
    # A missing or unusable lap clock alone says nothing about a speed reading.
    return decision["included"] or decision["reasons"] in (["missing_duration"], ["invalid_duration"])


def has_measurements(rows, decisions):
    for row, decision in zip(rows, decisions):
        if decision["included"] and any(map(_valid, row.get("sectors_us") or [])):
            return True
        if _speed_allowed(decision) and any(map(_valid, row.get("speeds_kmh", {}).values())):
            return True
    return False


def _seconds(us):
    return us / 1_000_000 if us is not None else None


def _summary(samples, speed=False):
    # Sort equal values by lap, then driver for constructor maxima.
    best, lap, driver = min(samples, key=lambda s: (-s[0] if speed else s[0], s[1], s[2]),
                            default=(None, None, None))
    middle = median(s[0] for s in samples) if len(samples) >= 2 else None
    result = {"count": len(samples), "lap": lap, "rank": None}
    if speed:
        result.update(max_kmh=best, median_kmh=middle, gap_kmh=None, driver=driver)
    else:
        result.update(best_s=_seconds(best), median_s=_seconds(middle), gap_s=None)
    return result


def _rank(items, speed=False):
    metric, gap = ("max_kmh", "gap_kmh") if speed else ("best_s", "gap_s")
    ranked = sorted((r for r in items if r["count"]), key=lambda r: r[metric], reverse=speed)
    previous = None
    for position, item in enumerate(ranked, 1):
        if item[metric] != previous:
            previous, rank = item[metric], position
        item["rank"] = rank
        item[gap] = round(abs(item[metric] - ranked[0][metric]), 6)


def _ideal(samples, complete):
    best = [min(column, default=None) for column in samples]
    total = sum(s[0] for s in best) if all(best) else None
    result = {"ideal_s": _seconds(total), "sector_laps": [s[1] if s else None for s in best],
              "complete_count": len(complete), "actual_s": None, "actual_lap": None,
              "comparable_ideal_s": None, "comparable_sector_laps": None, "difference_s": None,
              "limitation": None}
    if not complete:
        result["limitation"] = ("Ideal lap requires all three sectors." if total is None
                                else "No eligible lap has all three sectors.")
        return result
    actual, lap, _ = min(complete)
    minima = [min((times[i], number) for _, number, times in complete) for i in range(3)]
    comparable = sum(t for t, _ in minima)
    result.update(actual_s=_seconds(actual), actual_lap=lap, comparable_ideal_s=_seconds(comparable),
                  comparable_sector_laps=[n for _, n in minima])
    if actual < comparable or any(abs(duration - sum(times)) > ROUNDING_US for duration, _, times in complete):
        result["limitation"] = "Lap and sector times disagree."
    else:
        result["difference_s"] = _seconds(actual - comparable)
    return result


def _driver(entry, policy, conditions, needs_selection, team_samples):
    rows, name = entry["laps"], entry["driver"]
    selected = evaluate_laps(rows, policy, conditions=conditions)
    recorded = selected if policy == "recorded" else evaluate_laps(rows, "recorded")
    sectors = [[], [], []]
    speeds = {key: [] for key in SPEED_POINTS}
    complete, points, recorded_times = [], [], []
    for row, decision, base in zip(rows, selected["decisions"], recorded["decisions"]):
        lap = row["lap"]
        if base["included"]:
            recorded_times.append(row["lap_us"])
        if _speed_allowed(base):
            for key in SPEED_POINTS:
                value = row.get("speeds_kmh", {}).get(key)
                if _valid(value):
                    speeds[key].append((value, lap, name))
        if not decision["included"] or needs_selection:
            continue
        times = [v if _valid(v) else None for v in row.get("sectors_us") or [None] * 3]
        for column, value in zip(sectors, times):
            if value is not None:
                column.append((value, lap, name))
        if all(times):
            complete.append((row["lap_us"], lap, times))
        points.append({"lap": lap, "sectors_s": list(map(_seconds, times)), "conditions": row.get("conditions")})
    if entry.get("team"):
        for key, readings in speeds.items():
            team_samples[entry["team"]][key].extend(readings)
    return {
        "driver": name, "team": entry.get("team"), "available": len(rows), "included": len(points),
        "fastest_recorded_s": _seconds(min(recorded_times, default=None)),
        "sectors": [_summary(column) for column in sectors], "ideal": _ideal(sectors, complete),
        "speeds": {key: _summary(values, True) for key, values in speeds.items()}, "laps": points,
    }, selected


def analyze_insights(entries, policy, conditions=None):
    weather = {r.get("conditions") for e in entries for r in e["laps"]}
    mixed = {"wet", "dry"} <= weather
    needs_selection = mixed and policy == "representative" and conditions is None
    insufficient = needs_selection
    teams = defaultdict(lambda: defaultdict(list))
    drivers, limitations = [], []
    uncertainties, exclusions, warnings = Counter(), Counter(), set()
    for entry in entries:
        driver, evidence = _driver(entry, policy, conditions, needs_selection, teams)
        drivers.append(driver)
        if entry["laps"] and evidence["status"] == "insufficient_coverage":
            insufficient = True
        uncertainties.update(evidence["uncertainty_counts"])
        warnings.update(evidence["quality_warnings"])
        for decision in evidence["decisions"]:
            if not decision["included"]:
                exclusions.update(decision["reasons"])
            elif needs_selection:
                exclusions["condition_selection_required"] += 1
    constructors = [{"team": team, "speeds": {k: _summary(v, True) for k, v in samples.items()}}
                    for team, samples in teams.items()]
    for i in range(3):
        _rank(d["sectors"][i] for d in drivers)
    for group in (drivers, constructors):
        for key in SPEED_POINTS:
            _rank((d["speeds"][key] for d in group), True)

    sector_counts = [sum(d["sectors"][i]["count"] for d in drivers) for i in range(3)]
    speed_counts = {k: sum(d["speeds"][k]["count"] for d in drivers) for k in SPEED_POINTS}
    available = sum(d["available"] for d in drivers)
    included = sum(d["included"] for d in drivers)
    ideals = sum(d["ideal"]["ideal_s"] is not None for d in drivers)
    sector_status = "ok" if any(sector_counts) else "unavailable"
    if available and not included:
        sector_status = "insufficient_coverage" if insufficient else "no_eligible_laps"
    if needs_selection:
        warnings.add("condition_selection_required")
        limitations.append("Choose dry or wet conditions.")
    elif policy == "representative" and available and not included:
        limitations.append("No laps meet the representative criteria.")
    elif not any(sector_counts):
        limitations.append("Sector timing unavailable for this selection.")
    elif not ideals:
        limitations.append("Ideal lap requires all three sectors.")
    if mixed and not conditions:
        limitations.append("This session includes wet and dry laps.")
    if None in weather or (policy == "timing_only" and uncertainties["unknown_track_status"]):
        limitations.append("Track conditions could not be fully verified.")
    if not speed_counts["st"]:
        limitations.append("Speed trap readings unavailable.")
    elif speed_counts["st"] < available:
        limitations.append("Speed trap coverage is incomplete.")
    return {
        "policy": policy, "policy_version": POLICY_VERSION, "conditions": conditions,
        "speed_scope": "all_recorded", "drivers": drivers, "constructors": constructors,
        "availability": {"sectors": any(sector_counts), "ideal": bool(ideals),
                         "speeds": {k: bool(v) for k, v in speed_counts.items()}},
        "coverage": {"sector_status": sector_status, "available": available, "included": included, "sectors": sector_counts,
                     "ideal_drivers": ideals, "speeds": speed_counts, "mixed_conditions": mixed,
                     "unknown_conditions": None in weather, "limitations": limitations},
        "diagnostics": {"uncertainty_counts": dict(uncertainties), "exclusion_counts": dict(exclusions),
                        "warnings": sorted(warnings)},
    }
