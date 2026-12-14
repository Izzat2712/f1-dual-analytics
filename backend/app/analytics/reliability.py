"""Race reliability from recorded entries and explicit snapshot evidence."""

from __future__ import annotations

import re
from collections import Counter, defaultdict

from ..core.config import is_cancelled_round
from ..season_data import normalize_constructor_name, power_unit_for_team
from .drivers import canonical_driver_name


LAPPED = re.compile(r"\+?[1-9]\d* laps?")
RACE_TIME = re.compile(r"\+?\d+(?::[0-5]\d){0,2}\.\d+")
POWER_UNIT = {"engine", "turbo", "power unit"}
MECHANICAL = POWER_UNIT | {
    "brakes", "gearbox", "suspension", "electrical", "wheel nut", "driveshaft",
    "hydraulics", "oil leak", "mechanical", "power loss", "fuel pressure",
    "water leak", "water pressure", "cooling system", "water pump", "fuel leak",
    "fuel pump", "differential",
}
INCIDENT = {"accident", "collision", "collided", "collision damage", "spun off"}
# The recorded issue is known. These labels alone leave the mechanism unresolved.
OTHER_CAUSES = {"rear wing", "front wing", "undertray", "damage", "puncture", "vibrations"}
RETIREMENTS = ("mechanical", "incident", "other_retirement", "unknown_retirement")
OUTCOMES = (
    "finished", *RETIREMENTS, "other_non_finish", "dns", "withdrawal",
    "disqualified", "unknown",
)
EXPLICIT_OUTCOMES = {
    "dns": "dns", "did not start": "dns",
    "withdrew": "withdrawal", "withdrawn": "withdrawal", "withdrawal": "withdrawal",
    "disqualified": "disqualified", "dsq": "disqualified", "excluded": "disqualified",
    "illness": "other_non_finish", "did not qualify": "other_non_finish", "dnq": "other_non_finish",
}
MISSING = {"", "-", "+-", "n/a", "unknown"}


def classify_race_result(row: dict) -> dict:
    """Return an exclusive outcome, nullable start evidence and optional recorded cause."""
    status = str(row.get("status") or "").strip().casefold()
    time = str(row.get("time") or "").strip().casefold()
    # Some snapshots use the time field for status labels. Prefer an explicit status.
    label = time if status in MISSING else status
    cause = None
    recorded_laps = str(row.get("laps") or "")
    has_start_evidence = (
        bool(re.fullmatch(r"[1-9]\d*", recorded_laps))
        or bool(RACE_TIME.fullmatch(time) and any(digit in time for digit in "123456789"))
        or bool(LAPPED.fullmatch(time))
        or time == "lapped"
    )
    if label in {"finished", "lapped"} or LAPPED.fullmatch(label):
        outcome, started = "finished", True
    elif label in MECHANICAL:
        outcome, started, cause = "mechanical", True, label
    elif label in INCIDENT:
        outcome, started, cause = "incident", True, label
    elif label in OTHER_CAUSES:
        outcome, started, cause = "other_retirement", True, label
    elif label in {"retired", "dnf", "did not finish"}:
        outcome, started = "unknown_retirement", True
    else:
        outcome = EXPLICIT_OUTCOMES.get(label, "unknown")
        if outcome in {"dns", "withdrawal"} or label in {"did not qualify", "dnq"}:
            started = None if has_start_evidence else False
        else:
            started = True if has_start_evidence else None
    return {"outcome": outcome, "started": started, "retirement_cause": cause,
            "power_unit_failure": cause in POWER_UNIT}


def summarize(observations: list[dict]) -> dict:
    counts = Counter(row["outcome"] for row in observations)
    starts = sum(row["started"] is True for row in observations)
    unknown_starts = sum(row["started"] is None for row in observations)
    finish_denominator = sum(row["started"] is True and row["outcome"] != "unknown" for row in observations)
    retirements = sum(counts[key] for key in RETIREMENTS)
    known_causes = retirements - counts["unknown_retirement"]
    return {
        "entries": len(observations),
        "starts": starts,
        "finishes": counts["finished"],
        "retirements": retirements,
        "mechanical_retirements": counts["mechanical"],
        "power_unit_failures": sum(row["power_unit_failure"] for row in observations),
        "electrical_retirements": sum(row["retirement_cause"] == "electrical" for row in observations),
        "outcomes": {key: counts[key] for key in OUTCOMES},
        "finish_rate": counts["finished"] / finish_denominator if finish_denominator else None,
        "observed_mechanical_rate": counts["mechanical"] / starts
        if finish_denominator and (known_causes or not retirements) else None,
        "coverage": {
            "unknown_starts": unknown_starts,
            "known_outcomes": len(observations) - counts["unknown"],
            "finish_rate_starts": finish_denominator,
            "known_retirement_causes": known_causes,
            "cause_coverage": known_causes / retirements if retirements else None,
        },
    }


def build_season_reliability(snapshot: dict) -> dict:
    season = snapshot["season"]
    groups = {key: defaultdict(list) for key in ("constructors", "drivers", "power_units")}
    observations = []
    rounds = []
    for event in sorted(snapshot.get("rounds", []), key=lambda row: int(row["round"])):
        round_no = int(event["round"])
        if is_cancelled_round(season, round_no):
            continue
        entries = []
        for row in event.get("results") or []:
            driver = canonical_driver_name(season, row.get("driver")) or None
            team = normalize_constructor_name(season, row.get("team"))
            power_unit = power_unit_for_team(season, team)
            entry = {
                "driver": driver, "constructor": team, "power_unit": power_unit,
                "status": row.get("status"), "time": row.get("time"),
                **classify_race_result(row),
            }
            entries.append(entry)
            for key, name in (("constructors", team), ("drivers", driver), ("power_units", power_unit)):
                groups[key][name].append(entry)
        rounds.append({
            "round": round_no, "race": event.get("race"), "date": event.get("date"),
            "track": event.get("track"), "entries": entries,
        })
        observations.extend(entries)
    return {
        "season": season,
        "source": "published_season_snapshot",
        "generated_from": snapshot.get("generated_from"),
        "scope": "race",
        "overall": summarize(observations),
        **{key: [{"name": name, **summarize(rows)} for name, rows in members.items()]
           for key, members in groups.items()},
        "rounds": rounds,
        "warnings": [
            "Race results only. Reported finishes include explicit lapped finishes and do not establish official classification totals.",
            "Finish rate uses supported starts with known outcomes. Entries with uncertain starts or outcomes can limit coverage.",
            "Recorded mechanical retirements reflect available causes. Unknown causes can hide additional mechanical retirements.",
            "Power-unit group results describe the cars using each unit. Only engine, turbo and power unit labels count as power-unit failures. Electrical and power-loss labels leave the subsystem uncertain.",
        ],
    }
