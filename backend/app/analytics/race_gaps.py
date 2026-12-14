"""Measured intervals, with conservative as-of classification evidence."""

import math
import re
from collections import defaultdict
from datetime import datetime, timezone

from .race_control import parse_timestamp, positive_number

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
FRESH_US = 8_000_000
THRESHOLDS = (0.5, 1.0, 2.0)


def micros(value):
    stamp = parse_timestamp(value)
    if stamp:
        delta = stamp - EPOCH
        return (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds


def measurement(value):
    if isinstance(value, str):
        label = value.strip()
        laps = re.fullmatch(r"\+?([1-9]\d{0,2})\s*LAPS?", label, re.I)
        if laps:
            return f"+{laps[1]} LAP" + ("S" if laps[1] != "1" else "")
        if not re.fullmatch(r"\+?(?:\d+\.?\d*|\.\d+)", label):
            return None
        value = float(label)
    if type(value) in (int, float) and 0 <= value < math.inf:
        return value


def gap_change(samples):
    if len(samples) < 2 or samples[0][0] == samples[-1][0]:
        return None
    first, last = samples[0][1], samples[-1][1]
    if first is None or last is None:
        return None
    if isinstance(first, str) and isinstance(last, str):
        return {"unit": "laps", "value": int(last.split()[0]) - int(first.split()[0])}
    if not isinstance(first, str) and not isinstance(last, str):
        return {"unit": "seconds", "value": round(last - first, 6)}


def summarize(samples):
    seconds = [s[2] for s in samples if isinstance(s[2], (int, float))]
    close = []
    for threshold in THRESHOLDS:
        count = sum(value <= threshold for value in seconds)
        close.append({"seconds": threshold, "count": count,
                      "percent": round(100 * count / len(seconds), 2) if seconds else None})
    return {"samples": samples, "count": len(samples), "valid_intervals": len(seconds),
            "close": close, "gap_change": gap_change(samples)}


def analyze(rows, positions, identities):
    # Collapse identical values only, retaining explicit missing samples.
    unique = {}
    for row in rows:
        t, car = micros(row.get("date")), positive_number(row.get("driver_number"))
        if car and t is not None:
            unique[t, car, measurement(row.get("gap_to_leader")), measurement(row.get("interval"))] = None

    updates = defaultdict(set)
    for row in positions:
        t, car = micros(row.get("date")), positive_number(row.get("driver_number"))
        if car and t is not None:
            updates[t, car].add(positive_number(row.get("position")))
    changes = iter(sorted(updates.items()))
    pending = next(changes, None)
    latest, series = {}, defaultdict(list)
    for t, car, gap, interval in sorted(unique, key=lambda item: item[0]):
        while pending and pending[0][0] <= t:
            (stamp, number), ranks = pending
            latest[number] = (stamp, next(iter(ranks)) if len(ranks) == 1 else None)
            pending = next(changes, None)
        order = {}
        for number, (stamp, rank) in latest.items():
            if rank and t - stamp <= FRESH_US:
                order[rank] = number if rank not in order else None
        rank = latest.get(car, (None, None))[1]
        if order.get(rank) != car:
            rank = None
        ahead = order.get(rank - 1) if rank else None
        series[car].append([t, gap, interval, rank, ahead, order.get(1)])

    drivers = []
    for number, samples in series.items():
        name, team = identities.get(number, (None, None))
        drivers.append({"number": number, "driver": name, "team": team, **summarize(samples)})
    return drivers
