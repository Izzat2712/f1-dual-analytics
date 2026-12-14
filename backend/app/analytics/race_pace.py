"""Session-level distributions and one optional paired comparison."""

from collections import Counter
from statistics import mean, median, pstdev

from .eligibility import POLICY_VERSION, evaluate_laps
from .pace import compute_pace_stats

MIN_LAPS = 5


def lap_point(row, decision):
    point = {
        "lap": row["lap"],
        "lap_time_s": row["lap_us"] / 1_000_000 if row.get("lap_us") is not None else None,
        "included": decision["included"],
        "reasons": [] if decision["included"] else decision["reasons"],
    }
    for field in ("compound", "stint", "tyre_age_laps", "pit_in", "pit_out", "track_status",
                  "conditions", "accurate", "deleted", "generated", "reconstructed"):
        if row.get(field) is not None:
            point[field] = row[field]
    return point


def pace_summary(times):
    # Eight decimals preserve quarter-microsecond percentile steps.
    stats = compute_pace_stats([t / 1_000_000 for t in times], precision=8)
    summary = {key: stats[key] for key in ("median_pace_s", "fastest_lap_s", "slowest_lap_s", "consistency_iqr_s")}
    summary.update(
        mean_pace_s=round(mean(times) / 1_000_000, 6) if times else None,
        std_dev_s=round(pstdev(times) / 1_000_000, 6) if len(times) >= 2 else None,
        insufficient_sample=len(times) < MIN_LAPS,
    )
    return summary


def select_laps(rows, policy, conditions, needs_selection):
    result = evaluate_laps(rows, policy, conditions=conditions)
    if needs_selection and result["included"]:
        for decision in result["decisions"]:
            if decision["included"]:
                decision.update(included=False, reasons=["condition_selection_required"])
        result.update(included=0, excluded=len(rows), status="insufficient_coverage")
        result["quality_warnings"].append("condition_selection_required")
    return result


def _driver(entry, policy, conditions, needs_selection):
    rows = entry["laps"]
    result = select_laps(rows, policy, conditions, needs_selection)
    points = [lap_point(row, decision) for row, decision in zip(rows, result["decisions"])]
    times = [row["lap_us"] for row, point in zip(rows, points) if point["included"]]
    recorded = result["included"] if policy == "recorded" else evaluate_laps(rows, "recorded")["included"]
    summary = pace_summary(times)
    summary.update(
        pace_rank=None, consistency_rank=None, relative_pace_s=None,
    )
    driver = {
        "driver": entry["driver"], "team": entry.get("team"), "laps": points,
        "recorded": recorded, "summary": summary,
        **{key: result[key] for key in ("status", "available", "included", "excluded",
                                       "coverage", "uncertainty_counts", "quality_warnings")},
    }
    return driver


def analyze_session(entries, policy, conditions=None):
    needs_selection = policy == "representative" and conditions is None and {
        "wet", "dry"
    }.issubset(row.get("conditions") for entry in entries for row in entry["laps"])
    drivers = [_driver(entry, policy, conditions, needs_selection) for entry in entries]
    ranked = [d["summary"] for d in drivers if d["included"] >= MIN_LAPS]
    for metric, field in (("median_pace_s", "pace_rank"), ("consistency_iqr_s", "consistency_rank")):
        previous = None
        for position, item in enumerate(sorted(ranked, key=lambda x: x[metric]), 1):
            if item[metric] != previous:
                rank = position
                previous = item[metric]
            item[field] = rank
    if ranked:
        best = min(item["median_pace_s"] for item in ranked)
        for item in ranked:
            item["relative_pace_s"] = round(item["median_pace_s"] - best, 8)

    totals = {key: sum(d[key] for d in drivers) for key in ("available", "recorded", "included", "excluded")}
    coverage = Counter()
    uncertainties = Counter()
    warnings = {"independent_samples", "unadjusted_pace"}
    for driver in drivers:
        coverage.update(driver["coverage"])
        uncertainties.update(driver["uncertainty_counts"])
        warnings.update(driver["quality_warnings"])
    if not totals["available"]:
        status = "unavailable"
    elif not totals["included"]:
        status = "insufficient_coverage" if any(
            d["available"] and d["status"] == "insufficient_coverage" for d in drivers
        ) else "no_eligible_laps"
    else:
        status = "ok" if ranked else "insufficient_sample"
    if policy == "timing_only":
        warnings.add("green_running_unverified")
    timed = sum(d["recorded"] > 0 for d in drivers)
    if timed < len(drivers):
        warnings.add("partial_driver_coverage")
    return {
        "policy": policy, "policy_version": POLICY_VERSION, "conditions": conditions,
        "minimum_laps": MIN_LAPS, "status": status, "drivers": drivers,
        "quality": {**totals, "timed_drivers": timed, "ranked_drivers": len(ranked), "coverage": dict(coverage),
                    "uncertainty_counts": dict(uncertainties), "warnings": sorted(warnings)},
    }


def compare_drivers(a, b):
    """Match by observed lap number only. Clock times can differ."""
    other = {p["lap"]: p["lap_time_s"] for p in b["laps"] if p["included"]}
    pairs = []
    for point in a["laps"]:
        lap = point["lap"]
        if point["included"] and lap in other:
            time_a, time_b = point["lap_time_s"], other[lap]
            pairs.append({"lap": lap, "a_s": time_a, "b_s": time_b, "delta_s": round(time_a - time_b, 6)})
    deltas = [p["delta_s"] for p in pairs]
    return {
        "driver_a": a["driver"], "driver_b": b["driver"], "matched": len(pairs), "laps": pairs,
        "median_delta_s": median(deltas) if deltas else None,
        "mean_delta_s": round(mean(deltas), 6) if deltas else None,
        "insufficient_sample": len(pairs) < MIN_LAPS, "warning": "lap_numbers_not_clock_times",
    }
