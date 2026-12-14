from __future__ import annotations

import re
from collections import Counter, defaultdict
from itertools import combinations
from math import isfinite
from statistics import mean, median

from ..core.config import is_cancelled_round
from ..season_data import normalize_constructor_name
from .drivers import canonical_driver_name, normalize_driver_name_key
from .timing import parse_lap_time_to_seconds


SECTIONS = {"race": "results", "qualifying": "qualifying", "sprint": "sprint"}
LAPPED = re.compile(r"\+?[1-9]\d* laps?", re.IGNORECASE)
RESULT_TIME = re.compile(r"(?:\+\d+(?::[0-5]\d)?|\d+:(?:[0-5]\d:)?[0-5]\d)\.\d+")
LAP_TIME = re.compile(r"(?:\d+:[0-5]\d|\d+)\.\d+")
# Earlier snapshots record retirement causes in place of a generic status.
RETIREMENTS = {
    "dnf", "did not finish", "retired", "accident", "collided", "collision",
    "collision damage", "spun off", "brakes", "gearbox", "engine", "power unit",
    "suspension", "electrical", "wheel nut", "driveshaft", "turbo", "hydraulics",
    "oil leak", "rear wing", "mechanical", "power loss", "puncture", "damage",
    "fuel pressure", "water leak", "water pressure", "undertray", "cooling system",
    "water pump", "fuel leak", "front wing", "vibrations", "fuel pump", "differential",
}
EXCLUDED_STATUS = {
    "dns": "did_not_start", "did not start": "did_not_start",
    "dnq": "did_not_qualify", "did not qualify": "did_not_qualify",
    "dsq": "disqualified", "disqualified": "disqualified", "excluded": "disqualified",
    "withdrawn": "withdrawn", "withdrew": "withdrawn", "withdrawal": "withdrawn",
}


def number(value):
    if isinstance(value, bool):
        return None
    try:
        numeric = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return numeric if isfinite(numeric) else None


def recorded_position(row):
    value = number(row.get("position"))
    return int(value) if value is not None and value > 0 and value.is_integer() else None


def status_value(value):
    return str(value or "").strip().casefold()


def position_exclusion(row, session):
    status = status_value(row.get("status"))
    time = str(row.get("time") or "").strip()
    for value in (status, status_value(time)):
        if value in EXCLUDED_STATUS:
            return EXCLUDED_STATUS[value]
        if value in RETIREMENTS:
            return "retired"
    if session == "qualifying":
        return None if recorded_position(row) is not None else "missing_position"

    if status not in {"", "-", "n/a", "unknown"}:
        supported = status in {"finished", "lapped"} or LAPPED.fullmatch(status)
    elif LAPPED.fullmatch(time):
        supported = True
    elif RESULT_TIME.fullmatch(time):
        seconds = parse_lap_time_to_seconds(time.lstrip("+"))
        supported = isfinite(seconds) and (seconds > 0 or time.startswith("+"))
    else:
        supported = False
    if not supported:
        return "missing_finish_evidence"
    return None if recorded_position(row) is not None else "missing_position"


def round_sessions(season, round_data, names):
    """Index actual rows and resolve only missing qualifying teams."""
    evidence = defaultdict(set)
    sections = {}
    for section in (*SECTIONS.values(), "sprint_qualifying"):
        rows = sections[section] = {}
        for row in round_data.get(section) or []:
            name = canonical_driver_name(season, row.get("driver"))
            driver = normalize_driver_name_key(name)
            if not driver:
                continue
            names[driver] = min(name, names.get(driver, name))
            team = normalize_constructor_name(season, row.get("team")) or None
            if team:
                evidence[driver].add(team)
            rows[driver] = (row, team) if driver not in rows else (None, None)

    sessions = {session: sections[section] for session, section in SECTIONS.items()}
    unresolved = 0
    for driver, (row, team) in sessions["qualifying"].items():
        if row is not None and not team and len(evidence[driver]) == 1:
            team = next(iter(evidence[driver]))
            sessions["qualifying"][driver] = row, team
        if not team:
            unresolved += 1
    return sessions, unresolved


def session_observation(entries, team, drivers, session, available=True):
    rows = []
    shared = True
    for driver in drivers:
        if driver not in entries:
            shared = False
            rows.append(None)
            continue
        row, assigned_team = entries[driver]
        if row is None or assigned_team != team:
            shared = False
            reason = "different_constructor" if assigned_team else "unresolved_identity"
            rows.append({"position": None, "reason": reason})
            continue
        entry = {"position": recorded_position(row), "reason": position_exclusion(row, session)}
        if session != "qualifying":
            entry["points"] = number(row.get("points"))
            entry["status"] = row.get("status") or None
        rows.append(entry)

    reasons = sorted({row["reason"] if row else "missing_result" for row in rows} - {None})
    outcome = None
    if available and not reasons:
        a, b = (row["position"] for row in rows)
        outcome = "a" if a < b else "b" if b < a else "tie"
    return {
        "available": available, "shared": shared, "rows": rows, "outcome": outcome,
        "reasons": reasons if available else [],
    }


def qualifying_delta(entries, drivers, qualifying):
    if not qualifying["shared"]:
        return None, None, "missing_shared_qualifying"
    if any(row["reason"] not in {None, "missing_position"} for row in qualifying["rows"]):
        return None, None, "excluded_qualifying_result"
    for segment in ("q3", "q2", "q1"):
        a, b = (lap_seconds(entries[driver][0].get(segment)) for driver in drivers)
        if a is not None and b is not None:
            return segment.upper(), round(a - b, 9), None
    return None, None, "no_common_valid_segment"


def lap_seconds(value):
    value = str(value or "").strip()
    seconds = parse_lap_time_to_seconds(value) if LAP_TIME.fullmatch(value) else None
    return seconds if seconds is not None and isfinite(seconds) and seconds > 0 else None


def h2h_summary(observations):
    outcomes = Counter(item["outcome"] for item in observations)
    return {
        "wins": [outcomes["a"], outcomes["b"]], "ties": outcomes["tie"],
        "comparable": sum(outcomes[key] for key in ("a", "b", "tie")),
        "excluded": outcomes[None],
        "exclusion_reasons": dict(Counter(reason for item in observations for reason in item["reasons"])),
        "retirements": [sum(row is not None and row["reason"] == "retired"
                            for row in (item["rows"][i] for item in observations)) for i in range(2)],
    }


def position_summary(observations, session):
    summary = h2h_summary(observations)
    averages, counts, wins, podiums = [], [], [], []
    for i in range(2):
        comparable = [item["rows"][i]["position"] for item in observations if item["outcome"]]
        supported = [item["rows"][i]["position"] for item in observations
                     if item["shared"] and item["rows"][i]["reason"] is None]
        averages.append(round(mean(comparable), 3) if comparable else None)
        counts.append(len(supported))
        wins.append(supported.count(1))
        podiums.append(sum(position <= 3 for position in supported))
    summary.update(average_position=averages, supported_positions=counts)
    if session == "race":
        summary.update(race_wins=wins, podiums=podiums)
    else:
        summary["poles"] = wins
    return summary


def points_summary(events):
    sessions = ("race", "sprint")
    totals = {key: {"eligible": 0, "recorded": [0, 0], "totals": [None, None]} for key in sessions}
    progression = []
    for event in events:
        for key in sessions:
            session = event[key]
            if not session["available"] or "different_constructor" in session["reasons"]:
                continue
            total = totals[key]
            total["eligible"] += 1
            for i, row in enumerate(session["rows"]):
                points = row.get("points") if row else None
                if points is not None:
                    total["recorded"][i] += 1
                if total["recorded"][i] == total["eligible"]:
                    total["totals"][i] = round((total["totals"][i] or 0) + points, 9)
                else:
                    total["totals"][i] = None
        eligible = [total for total in totals.values() if total["eligible"]]
        combined = [
            round(sum(total["totals"][i] for total in eligible), 9)
            if eligible and all(total["totals"][i] is not None for total in eligible) else None
            for i in range(2)
        ]
        progression.append({"round": event["round"], "points": combined})
    totals["combined"] = {
        "eligible": sum(totals[key]["eligible"] for key in sessions),
        "recorded": [sum(totals[key]["recorded"][i] for key in sessions) for i in range(2)],
        "totals": progression[-1]["points"],
    }
    return totals, progression


def build_teammate_comparisons(snapshot):
    season = snapshot["season"]
    pairs = defaultdict(list)
    names = {}
    unresolved_rounds = []
    for round_data in sorted(snapshot.get("rounds", []), key=lambda item: item["round"]):
        round_no = round_data["round"]
        if is_cancelled_round(season, round_no):
            continue
        sessions, unresolved = round_sessions(season, round_data, names)
        if unresolved:
            unresolved_rounds.append({"round": round_no, "count": unresolved})
        round_pairs = set()
        for entries in sessions.values():
            teams = defaultdict(list)
            for driver, (row, team) in entries.items():
                if row is not None and team:
                    teams[team].append(driver)
            for team, drivers in teams.items():
                round_pairs.update((team, a, b) for a, b in combinations(sorted(drivers), 2))

        summary = round_data.get("summary") or {}
        sprint_available = bool(sessions["sprint"] or summary.get("had_sprint") or round_data.get("sprint_qualifying"))
        for team, a, b in round_pairs:
            drivers = (a, b)
            event = {
                "round": round_no, "race_name": round_data.get("race"),
                "circuit": (round_data.get("track") or {}).get("name") or summary.get("circuit"),
            }
            for session, entries in sessions.items():
                event[session] = session_observation(entries, team, drivers, session, session != "sprint" or sprint_available)
            segment, delta, reason = qualifying_delta(sessions["qualifying"], drivers, event["qualifying"])
            event["qualifying"].update(segment=segment, delta_seconds=delta, timing_exclusion=reason)
            pairs[team, a, b].append(event)

    pairings = []
    for (team, a, b), events in sorted(pairs.items()):
        race = position_summary([event["race"] for event in events], "race")
        qualifying = position_summary([event["qualifying"] for event in events], "qualifying")
        deltas = [event["qualifying"]["delta_seconds"] for event in events if event["qualifying"]["segment"]]
        qualifying.update(timed=len(deltas), median_delta_seconds=median(deltas) if deltas else None)
        sprint = h2h_summary([event["sprint"] for event in events if event["sprint"]["available"]])
        points, progression = points_summary(events)
        pairings.append({
            "constructor": team, "drivers": [names[a], names[b]], "shared_rounds": [event["round"] for event in events],
            "race": race, "qualifying": qualifying, "sprint": sprint,
            "points": points, "points_progression": progression, "events": events,
        })
    return {
        "season": season, "source": "published_season_snapshot", "generated_from": snapshot.get("generated_from"),
        "constructors": sorted({pair["constructor"] for pair in pairings}), "pairings": pairings,
        "coverage": {
            "unresolved_qualifying": unresolved_rounds,
            "limitations": [
                "Finishing evidence does not establish official classified status.",
                "Sprint rows can lack both a recorded time and a finishing status.",
                "Qualifying team is inferred only from unambiguous evidence in the same round.",
            ],
        },
    }
