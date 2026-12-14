"""Normalize reported race control observations without filling coverage gaps."""

import re
from collections import Counter
from datetime import datetime, timezone
from hashlib import sha256


FLAGS = {
    "GREEN": "green_flag", "YELLOW": "yellow_flag", "DOUBLE YELLOW": "double_yellow_flag",
    "RED": "red_flag", "BLUE": "blue_flag", "CHEQUERED": "chequered_flag",
}
SESSION_STATUS = {
    "STARTED": "session_start", "SUSPENDED": "session_suspended",
    "RESUMED": "session_resumed", "RESTARTED": "session_resumed",
    "FINISHED": "session_finished", "ENDED": "session_finished", "ABORTED": "session_aborted",
}
SUMMARY_CATEGORIES = {
    "yellow_notifications": {"yellow_flag", "double_yellow_flag"},
    "red_notifications": {"red_flag"},
    "safety_car_deployments": {"safety_car_deployed"},
    "virtual_safety_car_deployments": {"virtual_safety_car_deployed"},
    "penalty_notifications": {"penalty"},
    "session_status_notifications": {*SESSION_STATUS.values(), "session_status"},
}
STARTS = {"red_flag": "red_flag", "session_suspended": "red_flag",
          "safety_car_deployed": "safety_car", "virtual_safety_car_deployed": "virtual_safety_car"}
ENDS = {"session_resumed": "red_flag", "safety_car_ended": "safety_car",
        "virtual_safety_car_ended": "virtual_safety_car"}


def positive_number(value):
    try:
        number = int(str(value))
    except ValueError:
        return None
    return number if number > 0 else None


def _label(value):
    return value.strip() if isinstance(value, str) and value.strip() else None


def _token(value):
    return " ".join((value or "").upper().replace("_", " ").split())


def parse_timestamp(value):
    try:
        date = datetime.fromisoformat((_label(value) or "").replace("Z", "+00:00"))
    except ValueError:
        return None
    return date.astimezone(timezone.utc) if date.utcoffset() is not None else None


def _classify(provider_category, flag, message):
    category = _token(provider_category).replace(" ", "")
    if flag or category == "FLAG":
        return FLAGS.get(flag, "flag")

    safety_car = re.match(r"^(VIRTUAL SAFETY CAR|VSC|SAFETY CAR)(?:\s+|$)(.*)$", message)
    if safety_car or category in {"SAFETYCAR", "VIRTUALSAFETYCAR"}:
        virtual = (safety_car and safety_car[1] != "SAFETY CAR") or category == "VIRTUALSAFETYCAR"
        kind = "virtual_safety_car" if virtual else "safety_car"
        action = safety_car[2] if safety_car else ""
        if action == "DEPLOYED":
            return kind + "_deployed"
        if action in {"ENDED", "WITHDRAWN"}:
            return kind + "_ended"
        return kind

    status = re.fullmatch(r"(?:SESSION |RACE |SPRINT )?(STARTED|SUSPENDED|RESUMED|RESTARTED|FINISHED|ENDED|ABORTED)", message)
    if status and (category == "SESSIONSTATUS" or " " in message):
        return SESSION_STATUS[status[1]]
    if category == "SESSIONSTATUS":
        return "session_status"

    notice = re.sub(r"^(?:FIA )?STEWARDS:\s*", "", message)
    if re.search(r"\b(?:UNDER INVESTIGATION|WILL BE INVESTIGATED)\b", notice):
        return "investigation"
    if re.match(r"^INCIDENT\b.*\bNOTED\b", notice):
        return "investigation"
    if re.match(
        r"^(?:(?:\d+[- ]SECOND(?: STOP(?:/| AND |-)GO)?(?: TIME)?|DRIVE[- ]THROUGH|STOP(?:/| AND |-)GO)"
        r" PENALTY\b|PENALTY (?:IMPOSED|GIVEN)\b|DISQUALIFIED\b)", notice,
    ) or re.match(r"^CAR \d+(?: \([A-Z]{3}\))? (?:HAS BEEN )?DISQUALIFIED\b", notice):
        return "penalty"
    return "other"


def normalize_events(rows, drivers):
    observations = []
    seen = Counter()
    for row in rows:
        stamp = parse_timestamp(row.get("date"))
        lap = positive_number(row.get("lap_number"))
        number = positive_number(row.get("driver_number"))
        sector = positive_number(row.get("sector"))
        message = row.get("message") if isinstance(row.get("message"), str) else None
        provider_category = _label(row.get("category"))
        flag = _token(_label(row.get("flag"))) or None
        scope = _token(_label(row.get("scope"))).lower() or None
        signature = (stamp, lap, number, sector, message, provider_category, flag, scope)
        # Identical untimed announcements may have been made at different times.
        seen[signature] += 1
        if stamp is not None and seen[signature] > 1:
            continue
        digest = sha256(repr((signature, seen[signature])).encode()).hexdigest()[:16]
        driver, team = drivers.get(number, (None, None))
        observations.append((stamp, {
            "id": digest,
            "timestamp": stamp.isoformat() if stamp else None, "lap": lap,
            "category": _classify(provider_category, flag, _token(message)),
            "provider_category": provider_category, "flag": flag, "scope": scope,
            "sector": sector, "driver_number": number, "driver": driver, "team": team,
            "message": message,
        }))
    observations.sort(key=lambda row: (row[0] is None, row[0]))
    return [event for _, event in observations]


def summarize(events, *, available):
    return {key: sum(event["category"] in categories for event in events) if available else None
            for key, categories in SUMMARY_CATEGORIES.items()}


def interruption_intervals(events):
    active = {}
    intervals = []
    boundaries = [e for e in events if e["scope"] in (None, "track", "global")
                  and e["sector"] is None and e["driver_number"] is None]
    # Untimed boundaries cannot be ordered. Preserve starts but do not pair an ambiguous kind.
    ambiguous = {STARTS.get(e["category"]) or ENDS.get(e["category"])
                 for e in boundaries if e["timestamp"] is None}
    terminal = {"session_finished", "session_aborted", "chequered_flag"}
    for event in boundaries:
        if event["timestamp"] is None:
            if event["category"] in terminal:
                ambiguous.update(STARTS.values())
            if event["category"] in STARTS:
                ambiguous.update(("safety_car", "virtual_safety_car"))
    for event in boundaries:
        category = event["category"]
        if category in terminal:
            active.clear()
        if kind := STARTS.get(category):
            if kind == "red_flag":
                active.pop("safety_car", None)
                active.pop("virtual_safety_car", None)
                previous = active.get(kind)
                if previous and previous[0] != category:
                    start = previous[1]
                    same_lap = start["start_lap"] is not None and start["start_lap"] == event["lap"]
                    same_time = start["start_timestamp"] is not None and start["start_timestamp"] == event["timestamp"]
                    if same_lap or same_time:
                        continue
            else:
                active.pop("safety_car" if kind == "virtual_safety_car" else "virtual_safety_car", None)
            interval = {"kind": kind, "start_event_id": event["id"],
                        "start_timestamp": event["timestamp"], "start_lap": event["lap"],
                        "end_event_id": None, "end_timestamp": None, "end_lap": None}
            intervals.append(interval)
            active[kind] = (category, interval)
        if kind := ENDS.get(category):
            previous = active.pop(kind, None)
            if previous and kind not in ambiguous:
                interval = previous[1]
                if interval["start_timestamp"] < event["timestamp"]:
                    interval.update(end_event_id=event["id"], end_timestamp=event["timestamp"], end_lap=event["lap"])
    return intervals
