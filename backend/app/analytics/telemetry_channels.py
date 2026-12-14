"""Channel exposure and bounded transitions on independent native time runs."""

from collections import Counter

from .telemetry import MAX_GAP_S, to_float_or_none
from .telemetry_comparison import lap_profile

OFF, APPLY, FULL = 2, 5, 98


def _boundary(left, right, time, utc, distance):
    # The earlier state holds until the next observation. Speed is continuous.
    row = dict(left, elapsed_s=time, utc=utc, estimated_distance_m=distance)
    if time == right["elapsed_s"]:
        row["speed"] = right["speed"]
    elif left["speed"] is None or right["speed"] is None:
        row["speed"] = None
    else:
        fraction = (time - left["elapsed_s"]) / (right["elapsed_s"] - left["elapsed_s"])
        row["speed"] += fraction * (right["speed"] - left["speed"])
    return row


def _runs(trace, key, duration):
    """Yield closed support spans, including isolated readings with no exposure."""
    rows = trace["samples"]
    before, after = trace["_context"]
    first, last = rows[0], rows[-1]
    run = []
    reason = "unobserved"
    if first["elapsed_s"] == 0:
        reason = "lap_start"
    elif before and round(first["elapsed_s"] - before["elapsed_s"], 6) <= MAX_GAP_S:
        if before[key] is not None and first[key] is not None:
            distance = 0.0 if first["estimated_distance_m"] is not None else None
            run.append(_boundary(before, first, 0, trace["boundaries"]["start_utc"], distance))
            reason = "lap_start"
    for row in rows:
        if row[key] is None or row["break_before"]:
            stop = "missing" if row[key] is None else "gap"
            if run:
                yield run, reason, stop
            run = []
            reason = stop
        if row[key] is not None:
            run.append(row)
    if run:
        stop = "unobserved"
        if after:
            if round(after["elapsed_s"] - last["elapsed_s"], 6) > MAX_GAP_S:
                stop = "gap"
            elif after[key] is None:
                stop = "missing"
            else:
                run.append(_boundary(last, after, duration, trace["boundaries"]["end_utc"],
                                     trace["coverage"]["estimated_lap_distance_m"]))
                stop = "lap_end"
        yield run, reason, stop


def _point(row):
    return {k: row[k] for k in ("utc", "elapsed_s", "estimated_distance_m")}


def _exposure(key, value):
    if key == "throttle":
        return "off" if value <= OFF else "full" if value >= FULL else "partial"
    if key == "gear":
        return value
    if key == "brake":
        return "on" if value else "off"
    return "active" if value else "inactive"


def _pedal_state(value, previous=None):
    return True if value >= APPLY else False if value <= OFF else previous


def _transition(key, left, right, applied):
    a, b = left[key], right[key]
    if key == "throttle":
        state = _pedal_state(b, applied)
        kind = ("application" if state else "release") if applied is not None and state != applied else None
        return kind, state
    if a == b:
        return None, applied
    if key == "gear":
        return ("upshift" if b > a else "downshift"), applied
    if key == "brake":
        return ("application" if b else "release"), applied
    return ("activation" if b else "deactivation"), applied


def _interval(key, start, end, onset, release, prefix):
    seconds = round(end["elapsed_s"] - start["elapsed_s"], 6)
    event = {"id": prefix + start["utc"], "start": _point(start), "end": _point(end),
             "start_reason": onset, "end_reason": release, "supported_s": seconds or None,
             "complete": onset == release == "transition"}
    if key == "brake":
        a, b = start["speed"], end["speed"]
        event.update(start_kmh=a, end_kmh=b,
                     speed_reduction_kmh=a-b if seconds and a is not None and b is not None else None)
    else:
        event.update(start_raw=start["drs_raw"], end_raw=end["drs_raw"])
    return event


def _channel(trace, key, duration, spans):
    rows = trace["samples"]
    count = trace["coverage"]["channel_counts"][key]
    if key == "drs" and trace["provenance"]["drs"] == "unsupported":
        return {"available": False, "reason": "unsupported", "valid_samples": 0}
    prefix = f'{trace["session_key"]}:{trace["driver_number"]}:{trace["selected_lap"]}:{key}:'
    totals = Counter()
    events = []
    binary = key in ("brake", "drs")
    starts = ends = False
    run_count = 0
    for run, origin, stop in _runs(trace, key, duration):
        run_count += 1
        starts |= origin == "lap_start" and len(run) > 1
        ends |= stop == "lap_end"
        observations = iter(run)
        left = next(observations)
        active = left if binary and left[key] else None
        applied = _pedal_state(left[key]) if key == "throttle" else None
        for right in observations:
            if spans is not None:
                spans.append((left["elapsed_s"], right["elapsed_s"], left[key], right[key]))
            totals[_exposure(key, left[key])] += right["elapsed_s"] - left["elapsed_s"]
            kind, applied = _transition(key, left, right, applied)
            if kind and binary:
                if active is None:
                    active, origin = right, "transition"
                else:
                    events.append(_interval(key, active, right, origin, "transition", prefix))
                    active = None
            elif kind:
                events.append({"id": prefix + right["utc"], **_point(right), "kind": kind,
                               "from": left[key], "to": right[key]})
            left = right
        if active is not None:
            events.append(_interval(key, active, left, origin, stop, prefix))

    valid = round(sum(totals.values()), 6)
    result = {"available": bool(valid), "valid_samples": count, "valid_s": valid,
              "coverage_pct": 100 * valid / duration, "start_supported": starts, "end_supported": ends,
              "complete": starts and ends and run_count == 1 and not trace["timing_conflict"],
              "events": events, "exposure": None, "counts": None}
    if key == "drs":
        codes = {}
        for row in rows:
            raw = row["drs_raw"]
            state = "eligible" if row["drs"] == 0 and to_float_or_none(raw) == 8 else row["drs_state"]
            item = codes.setdefault((state, repr(raw)), {"raw": raw, "samples": 0, "state": state})
            item["samples"] += 1
        result["codes"] = list(codes.values())
    if not valid:
        result["reason"] = "no_supported_interval"
        return result
    states = {"brake": ("on", "off"), "throttle": ("full", "partial", "off"),
              "drs": ("active", "inactive"), "gear": sorted(totals)}[key]
    result["exposure"] = [{"state": state, "seconds": round(totals[state], 6),
                           "pct": 100 * round(totals[state], 6) / valid} for state in states]
    if binary:
        begin, finish = ("application", "release") if key == "brake" else ("activation", "deactivation")
        result["counts"] = {begin: sum(e["start_reason"] == "transition" for e in events),
                            finish: sum(e["end_reason"] == "transition" for e in events)}
    else:
        counts = Counter(e["kind"] for e in events)
        kinds = ("upshift", "downshift") if key == "gear" else ("application", "release")
        result["counts"] = {kind: counts[kind] for kind in kinds}
        if key == "gear":
            result["counts"]["multi_gear"] = sum(abs(e["to"] - e["from"]) > 1 for e in events)
    return result


def channel_analysis(trace, *, intervals=None):
    profile = lap_profile(trace)
    profile["eligibility"] = trace.get("eligibility")
    profile["speed_kmh"] = trace.get("stats", {}).get("speed")
    if not trace.get("samples"):
        return {"lap": profile, "available": False, "source": "unavailable", "channels": {},
                "diagnostics": {"reason": "trace_unavailable"}}
    duration = (trace["end"] - trace["start"]).total_seconds()
    channels = {
        key: _channel(trace, key, duration, intervals.setdefault(key, []) if intervals is not None else None)
        for key in ("brake", "throttle", "gear", "drs")
    }
    return {"lap": profile, "source": "openf1", "window_s": duration, "channels": channels,
            "available": any(c["available"] for c in channels.values()),
            "thresholds_pct": {"off_max": OFF, "apply_min": APPLY, "full_min": FULL},
            "limitations": ["Approximate lap boundaries and distance. Changes timed at first new reading.",
                            "Brake application only. Speed changes can have multiple causes.",
                            "Percentages cover valid time per channel. Pit status may be unknown."],
            "diagnostics": {k: trace["coverage"][k] for k in ("duplicates", "conflicts", "max_gap_s")}}
