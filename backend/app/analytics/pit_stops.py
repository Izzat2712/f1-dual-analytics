"""Recorded pit visits and independent distributions of compatible timings."""

from collections import defaultdict
from decimal import Decimal, InvalidOperation
from math import isfinite
from statistics import mean, median, pstdev, quantiles

from .race_control import parse_timestamp, positive_number

METRICS = ("stationary", "lane")
MIN_CONSISTENCY = 3


def _measurement(value, field, *, clock_duration=False):
    parts = str(value).strip().split(":")
    try:
        seconds = Decimal(parts[-1])
        if not seconds.is_finite() or seconds < 0:
            return None
        digits = max(0, min(6, -seconds.as_tuple().exponent))
        if clock_duration and len(parts) == 2 and parts[0].isdigit() and seconds < 60:
            seconds += Decimal(parts[0]) * 60
        elif len(parts) != 1:
            return None
        numeric = float(seconds)
    except (InvalidOperation, OverflowError, ValueError):
        return None
    return {"seconds": numeric, "digits": digits, "field": field} if isfinite(numeric) and numeric > 0 else None


def normalize_openf1_pits(rows, session_key):
    observations = []
    for row in rows:
        if str(row.get("session_key", session_key)) != str(session_key):
            continue
        number, lap = positive_number(row.get("driver_number")), positive_number(row.get("lap_number"))
        timestamp = parse_timestamp(row.get("date"))
        if not number or not (lap or timestamp):
            continue
        observations.append({
            "provider_driver": number, "lap": lap, "sequence": None,
            "timestamp": timestamp.isoformat() if timestamp else None,
            "stationary": _measurement(row.get("stop_duration"), "stop_duration"),
            "lane": _measurement(row.get("lane_duration"), "lane_duration")
                    or _measurement(row.get("pit_duration"), "pit_duration"),
        })
    return _unique(observations)


def normalize_jolpica_pits(rows):
    observations = []
    for row in rows:
        lap = positive_number(row.get("lap"))
        sequence = positive_number(row.get("stop"))
        clock = row.get("time")
        timestamp = None
        if isinstance(clock, str) and len(clock) == 8 and parse_timestamp(f"2000-01-01T{clock}+00:00"):
            timestamp = clock
        if not row.get("driverId") or not (lap or sequence or timestamp):
            continue
        observations.append({
            "provider_driver": row["driverId"], "lap": lap, "sequence": sequence,
            "timestamp": timestamp, "stationary": None,
            "lane": _measurement(row.get("duration"), "duration", clock_duration=True),
        })
    return _unique(observations)


def _unique(observations):
    unique = {}
    for index, row in enumerate(observations):
        timings = tuple(row[m]["seconds"] if row[m] else None for m in METRICS)
        identified = row["sequence"] is not None or row["timestamp"] is not None
        key = (row["provider_driver"], row["lap"], row["sequence"], row["timestamp"], timings) if identified else index
        previous = unique.get(key)
        if previous is None or (row["lane"] and row["lane"]["field"] == "lane_duration"):
            unique[key] = row
    return list(unique.values())


def difference(a, b):
    return float(Decimal(str(a)) - Decimal(str(b)))


def _stats(stops, metric):
    timed = [stop for stop in stops if stop[metric] is not None]
    if not timed:
        return dict.fromkeys(("fastest_s", "median_s", "mean_s", "slowest_s", "iqr_s", "std_dev_s",
                              "fastest_stop_id", "digits")) | {
            "valid_count": 0, "recorded_count": len(stops), "coverage": 0,
        }
    values = [Decimal(str(stop[metric]["seconds"])) for stop in timed]
    fastest = min(timed, key=lambda stop: stop[metric]["seconds"])
    consistent = len(values) >= MIN_CONSISTENCY
    quartiles = quantiles(values, method="inclusive") if consistent else None
    return {
        "fastest_s": float(min(values)), "median_s": float(median(values)),
        "mean_s": float(mean(values)), "slowest_s": float(max(values)),
        "iqr_s": float(quartiles[2] - quartiles[0]) if consistent else None,
        "std_dev_s": float(pstdev(values)) if consistent else None,
        "fastest_stop_id": fastest["id"], "digits": min(stop[metric]["digits"] for stop in timed),
        "valid_count": len(timed), "recorded_count": len(stops), "coverage": len(timed) / len(stops),
    }


def _rank(rows, field, value, output):
    measured = sorted((row for row in rows if value(row) is not None), key=value)
    previous = None
    rank = None
    for index, row in enumerate(measured, 1):
        current = value(row)
        if current != previous:
            rank, previous = index, current
        row[field][output] = rank


def _summaries(stops, field):
    groups = defaultdict(list)
    for stop in stops:
        if stop[field] and stop.get("driver_identified", True):
            groups[stop[field]].append(stop)
    rows = [
        {field: name, "team": group[0]["team"] if field == "driver" else name,
         **{metric: _stats(group, metric) for metric in METRICS}}
        for name, group in groups.items()
    ]
    for metric in METRICS:
        for stat in ("fastest", "median", "iqr"):
            for row in rows:
                row[metric][f"{stat}_rank"] = None
            _rank(rows, metric, lambda row: row[metric][f"{stat}_s"], f"{stat}_rank")
    return rows


def analyze_pit_stops(stops, source):
    for metric in METRICS:
        timed = [stop for stop in stops if stop[metric] is not None]
        _rank(timed, metric, lambda row: row[metric]["seconds"], "rank")
        best = min((stop[metric] for stop in timed), key=lambda measurement: measurement["seconds"], default=None)
        for stop in timed:
            measurement = stop[metric]
            measurement["delta_to_fastest_s"] = difference(measurement["seconds"], best["seconds"])
            measurement["delta_digits"] = min(measurement["digits"], best["digits"])
    for stop in stops:
        stationary, lane = (stop[metric] for metric in METRICS)
        stop["remaining_lane_s"] = (
            difference(lane["seconds"], stationary["seconds"])
            if source == "openf1" and stationary and lane and stationary["seconds"] <= lane["seconds"] else None
        )
    return {
        "stops": stops, "drivers": _summaries(stops, "driver"), "constructors": _summaries(stops, "team"),
        "availability": {metric: any(stop[metric] is not None for stop in stops) for metric in METRICS},
        "recorded_stop_count": len(stops), "consistency_min_samples": MIN_CONSISTENCY,
    }
