"""Plan and validate weekend updates around the existing PowerShell updater."""

from __future__ import annotations

import argparse
import json
import math
import os
import shutil
import subprocess
import sys
import tempfile
from datetime import datetime, timedelta, timezone
from functools import cache
from pathlib import Path

BACKEND = Path(__file__).resolve().parents[1]
ROOT = BACKEND.parent
sys.path.insert(0, str(BACKEND))

from app.season_data import (  # noqa: E402
    POSITIONS_CACHE_VERSION,
    classification_rows,
    fetch,
    fill_missing_qualifying_times,
    map_driver,
    validate_dataset,
)

RESULTS = {
    "qualifying": ("qualifying", "QualifyingResults", "qualifying"),
    "sprint": ("sprint", "SprintResults", "sprint"),
    "race": ("results", "Results", "results"),
}
COLUMNS = {
    "qualifying": ("position", "team", "q1", "q2", "q3"),
    "sprint": ("position", "team", "points", "time"),
    "race": ("position", "team", "points", "time", "grid", "status"),
}
SESSION_FIELDS = {
    "FirstPractice": "practice_1", "SecondPractice": "practice_2", "ThirdPractice": "practice_3",
    "SprintQualifying": "sprint_qualifying", "SprintShootout": "sprint_qualifying",
    "Qualifying": "qualifying", "Sprint": "sprint",
}


def load_json(path: Path) -> dict:
    if not path.exists():
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


def season_path(root: Path, year: int) -> Path:
    return root / "backend" / "data" / f"season_{year}.json"


def cache_path(root: Path, year: int, number: int, kind: str) -> Path:
    return season_path(root, year).parent / "positions_cache" / f"{year}_{number}_{kind}.json"


def season_years(now: datetime, override: int | None) -> list[int]:
    if override is not None:
        return [override]
    # Give late December classifications and rescheduled sessions time to arrive.
    return [now.year, now.year - 1] if now.month == 1 else [now.year]


def start_time(slot: dict) -> datetime:
    stamp = datetime.fromisoformat(f"{slot['date']}T{slot.get('time') or '00:00:00Z'}".replace("Z", "+00:00"))
    return stamp.replace(tzinfo=timezone.utc) if stamp.tzinfo is None else stamp.astimezone(timezone.utc)


def schedule(race: dict) -> dict[str, datetime]:
    slots = {kind: start_time(race[field]) for field, kind in SESSION_FIELDS.items() if race.get(field)}
    slots["race"] = start_time(race)
    return slots


def race_table(payload: dict) -> tuple[int, list[dict]]:
    mr = payload["MRData"]
    return int(mr["total"]), mr["RaceTable"]["Races"]


def get_calendar(year: int) -> list[dict]:
    total, races = race_table(fetch(f"{year}.json", limit=100))
    numbers = {int(race["round"]) for race in races}
    if len(races) != total or len(numbers) != total or any(int(race["season"]) != year for race in races):
        raise ValueError(f"Incomplete calendar for {year}")
    return races


def signatures(kind: str, rows: list[dict]) -> dict:
    return {row["driver"]: tuple(row.get(key) for key in COLUMNS[kind]) for row in rows}


def same_event(reference: dict, payload: dict) -> bool:
    return all(reference[key] == payload[key] for key in ("season", "round", "raceName")) and (
        reference["Circuit"]["circuitId"] == payload["Circuit"]["circuitId"]
    )


def sufficient_rows(kind: str, rows: list[dict], minimum: int) -> bool:
    if len(rows) < minimum or len(signatures(kind, rows)) != len(rows):
        return False
    if [row["position"] for row in rows] != list(range(1, len(rows) + 1)):
        return False
    if not all(row["driver"].strip() and row["team"] for row in rows):
        return False
    if kind == "qualifying":
        return bool(rows[0].get("q3") or rows[0].get("q2") or rows[0].get("q1"))
    return all(math.isfinite(row["points"]) for row in rows)


@cache
def get_roster(year: int, number: int) -> tuple[int, set[str]]:
    mr = fetch(f"{year}/{number}/drivers.json", limit=100)["MRData"]
    return int(mr["total"]), {row["driverId"] for row in mr["DriverTable"]["Drivers"]}


def get_classification(race: dict, kind: str) -> tuple[list[dict], dict]:
    year, number = int(race["season"]), int(race["round"])
    endpoint, field, _ = RESULTS[kind]
    total, found = race_table(fetch(f"{year}/{number}/{endpoint}.json", limit=100))
    if not found or len(found) != 1 or not same_event(race, found[0]):
        return [], {}
    result = found[0]
    raw = result.get(field, [])
    # Modern grids have 20 or 22 entries. Qualifying can legitimately exclude entries.
    grid_size = 22 if year >= 2026 else 20
    minimum = grid_size - (3 if kind == "qualifying" else 1)
    if len(raw) != total or total < minimum:
        return [], {}
    if kind == "qualifying":
        fill_missing_qualifying_times(year, number, result)
    rows = classification_rows(year, kind, result)
    if not sufficient_rows(kind, rows, minimum):
        return [], {}

    roster_total, roster = get_roster(year, number)
    driver_ids = {row["Driver"]["driverId"] for row in raw}
    if len(roster) != roster_total or len(driver_ids) != total:
        return [], {}
    # Roster may be empty ahead of the race. A classification must still clear the grid-size check.
    if roster and (len(roster - driver_ids) > (3 if kind == "qualifying" else 0)):
        return [], {}
    timing = {}
    if kind != "qualifying":
        completed = {map_driver(row["Driver"]): int(row["laps"]) for row in raw}
        if not all(row.get("status") for row in raw) or min(completed.values()) < 0 or completed[rows[0]["driver"]] <= 0:
            return [], {}
        timing = {"completed": completed, "winner": rows[0]["driver"], "winner_id": raw[0]["Driver"]["driverId"]}
    return rows, timing


def positions_valid(payload: dict, year: int, number: int, kind: str, timing: dict | None = None) -> bool:
    if (payload.get("season"), payload.get("round"), payload.get("session"), payload.get("cache_version")) != (
        year, number, kind, POSITIONS_CACHE_VERSION
    ):
        return False
    if payload.get("source") not in {"jolpica", "openf1"}:
        return False
    laps = payload.get("laps") or []
    if len(laps) < 2 or [lap.get("lap") for lap in laps] != list(range(len(laps))):
        return False
    if any(not any(type(value) is int and value > 0 for key, value in lap.items() if key != "lap") for lap in laps):
        return False
    completed = payload.get("completed_laps_by_driver") or {}
    if not timing:
        return max(completed.values(), default=0) >= len(laps) - 1
    expected = timing["completed"]
    winner = timing["winner"]
    race_laps = expected[winner]
    if race_laps <= 0 or len(laps) != race_laps + 1 or completed.get(winner, 0) < race_laps:
        return False
    known_drivers = {row["driver"] for row in payload.get("drivers", [])}
    if not set(expected).issubset(known_drivers):
        return False
    # The OpenF1 archive can omit the timing for an isolated lap (including lap one).
    tolerance = 1 if payload["source"] == "openf1" else 0
    return all(completed.get(name, 0) >= count - tolerance for name, count in expected.items())


def previous_rounds(data: dict) -> dict[int, dict]:
    return {int(row["round"]): row for row in data.get("rounds", [])}


def should_poll(slots: dict, now: datetime, cadence: str, latest: bool, pending: bool) -> bool:
    first = min(slots.values())
    last = max(slots.values())
    if first <= now <= last + timedelta(hours=48):
        return True
    return first <= now and ((cadence == "slow" and (latest or pending)) or (cadence == "manual" and latest))


def plan_updates(root: Path, now: datetime, season: int | None, number: int | None, cadence: str) -> list[dict]:
    tasks = []
    for year in season_years(now, season):
        races = get_calendar(year)
        print(f"{year}: {len(races)} scheduled Grands Prix.")
        if number is not None and not any(int(race["round"]) == number for race in races):
            raise ValueError(f"Round {number} is not in the {year} calendar.")
        old_rounds = previous_rounds(load_json(season_path(root, year)))
        latest = next((race for race in sorted(races, key=start_time, reverse=True) if start_time(race) <= now), None)
        for race in races:
            round_no = int(race["round"])
            slots = schedule(race)
            if number is not None and number != round_no:
                continue
            old = old_rounds.get(round_no, {})
            due = [kind for kind in RESULTS if kind in slots and slots[kind] <= now]
            missing = any(not old.get(RESULTS[kind][2]) for kind in due)
            recent = now <= max(slots.values()) + timedelta(days=21)
            if number is None and not should_poll(slots, now, cadence, race == latest, missing or recent):
                continue
            if not due:
                continue
            ready, timing_needed = [], {}
            for kind in due:
                field = RESULTS[kind][2]
                cache = load_json(cache_path(root, year, round_no, kind)) if kind != "qualifying" else {}
                if cadence != "manual" and not recent and race != latest and old.get(field):
                    continue
                rows, timing = get_classification(race, kind)
                if not rows:
                    print(f"{year} round {round_no} {kind}: awaiting a complete classification.")
                    continue
                changed = signatures(kind, rows) != signatures(kind, old.get(field, []))
                if changed or old.get("date") != race["date"]:
                    ready.append(kind)
                if (
                    timing and (kind != "sprint" or year >= 2023)
                    and (recent or race == latest or cadence == "manual")
                    and timing["completed"][timing["winner"]] > 0
                    and (changed or not positions_valid(cache, year, round_no, kind, timing))
                ):
                    timing_needed[kind] = timing
            if ready or timing_needed:
                print(f"{year} round {round_no}: classifications {ready}; timing candidates {list(timing_needed)}.")
                tasks.append({"race": race, "refresh": ready, "timing": timing_needed})
    return tasks


def check_standings(old: dict, new: dict) -> None:
    for standings_key, progression_key, identity in (
        ("driver_standings", "points_progression", "driver"),
        ("constructor_standings", "constructor_points_progression", "team"),
    ):
        before = {row[identity] for row in old.get(standings_key, [])}
        standings = {row[identity]: float(row["points"]) for row in new[standings_key]}
        if len(standings) != len(new[standings_key]) or not before.issubset(standings):
            raise ValueError(f"{standings_key} lost published entries")
        progression = new[progression_key]
        if [row["round"] for row in progression] != [row["round"] for row in new["rounds"]]:
            raise ValueError(f"Incomplete {progression_key}")
        if any(not math.isfinite(points) or abs(float(progression[-1].get(name, 0)) - points) > 1e-6
               for name, points in standings.items()):
            raise ValueError(f"{standings_key} disagree with {progression_key}")
        scorers = {row[identity] for race in new["rounds"] for field in ("results", "sprint")
                   for row in race[field] if row.get("points", 0)}
        if not scorers.issubset(standings):
            raise ValueError(f"Scoring sessions have incomplete {standings_key}")


def check_season(old: dict, new: dict, year: int, required: list[dict]) -> None:
    calendar = {int(race["round"]): race for race in get_calendar(year)}
    after = previous_rounds(new)
    if (new.get("season") != year or not calendar or after.keys() != calendar.keys()
            or len(new["rounds"]) != len(calendar)
            or new["rounds_summary"] != [row["summary"] for row in new["rounds"]]):
        raise ValueError("Generated season has an incomplete calendar or inconsistent summaries")
    validate_dataset(new)
    check_standings(old, new)
    before = previous_rounds(old)
    for number in before.keys() | after.keys():
        previous, current = before.get(number, {}), after.get(number, {})
        if current and (current["race"], current["date"]) != (calendar[number]["raceName"], calendar[number]["date"]):
            raise ValueError(f"Round {number} does not match the current calendar")
        if any(previous.get(field) for _, _, field in RESULTS.values()):
            if current.get("race") != previous["race"] or current.get("track") != previous["track"]:
                raise ValueError(f"Round {number} no longer refers to the published event")
        for kind, (_, _, field) in RESULTS.items():
            old_rows, new_rows = previous.get(field, []), current.get(field, [])
            original, generated = signatures(kind, old_rows), signatures(kind, new_rows)
            if len(generated) != len(new_rows) or not original.keys() <= generated.keys():
                raise ValueError(f"Round {number} lost published {kind} rows")
            if original == generated:
                continue
            confirmed, _ = get_classification(calendar[number], kind)
            if not confirmed or generated != signatures(kind, confirmed):
                raise ValueError(f"Round {number} {kind} could not be confirmed")
            if kind == "qualifying" and any(
                before_time and not after_time
                for name, fields in original.items()
                for before_time, after_time in zip(fields[2:], generated[name][2:])
            ):
                raise ValueError(f"Round {number} lost published qualifying times")
            if kind == "race" and any(
                fields[3] and fields[3].lstrip("+")[:1].isdigit() and generated[name][3] == generated[name][-1]
                for name, fields in original.items()
            ):
                raise ValueError(f"Round {number} lost published race times")
            if kind == "sprint" and any(fields[-1] and not generated[name][-1] for name, fields in original.items()):
                raise ValueError(f"Round {number} lost published sprint times")
        old_summary, new_summary = previous.get("summary", {}), current.get("summary", {})
        if old_summary.get("fastest_lap_time") and not new_summary.get("fastest_lap_time"):
            raise ValueError(f"Round {number} lost the published fastest lap time")
        old_grid = {row["driver"] for row in previous.get("sprint_qualifying", []) if row["position"] > 0}
        new_grid = {row["driver"] for row in current.get("sprint_qualifying", []) if row["position"] > 0}
        if not old_grid.issubset(new_grid):
            raise ValueError(f"Round {number} lost published sprint grid positions")
    for task in required:
        number = int(task["race"]["round"])
        for kind in task["refresh"]:
            if not after[number][RESULTS[kind][2]]:
                raise ValueError(f"Round {number} still has no {kind} classification")


def timing_available(race: dict, kind: str, timing: dict) -> bool:
    year, number = int(race["season"]), int(race["round"])
    last = timing["completed"][timing["winner"]]
    if kind == "race":
        _, found = race_table(fetch(f"{year}/{number}/laps/{last}.json", limit=100))
        if found and same_event(race, found[0]) and any(
            int(lap["number"]) == last and any(row["driverId"] == timing["winner_id"] for row in lap["Timings"])
            for lap in found[0].get("Laps", [])
        ):
            return True

    if year < 2023:
        return False
    from app.main import get_openf1_sessions, fetch_openf1

    start = schedule(race)[kind]
    sessions = [
        session for session in get_openf1_sessions(year, kind.title(), ingestion=True)
        if session.get("date_start") and abs(datetime.fromisoformat(session["date_start"]) - start) < timedelta(hours=12)
    ]
    if len(sessions) != 1:
        return False
    rows = fetch_openf1("laps", session_key=sessions[0]["session_key"], lap_number=last, ingestion=True)
    return any(row.get("lap_number") == last and row.get("lap_duration") for row in rows)


def run_updater(root: Path, year: int, number: int, kind: str, refresh: bool) -> None:
    command = [shutil.which("pwsh") or "pwsh", "-NoProfile", "-NonInteractive", "-File",
               str(root / "update-gp.ps1"), str(year), str(number), "-Session", kind, "-PythonExecutable", sys.executable]
    if not refresh:
        command.append("-SkipSeasonRefresh")
    subprocess.run(command, cwd=root, check=True, timeout=420 if refresh else 120,
                   env={**os.environ, "UPDATE_GP_STRICT_TIMING": "1", "PYTHONUNBUFFERED": "1"})


def keeps_timing(old: dict, new: dict) -> bool:
    # Compare prior real timing coverage even if the older cache format is stale.
    if old.get("source") not in {"jolpica", "openf1"}:
        return True
    before = old.get("completed_laps_by_driver") or {}
    after = new.get("completed_laps_by_driver") or {}
    if len(new["laps"]) < len(old.get("laps") or []):
        return False
    # Historical caches can use different capitalisation/aliases, so compare coverage by lap.
    for old_lap, new_lap in zip(old.get("laps") or [], new["laps"]):
        if sum(type(value) is int and value > 0 for key, value in old_lap.items() if key != "lap") > sum(
            type(value) is int and value > 0 for key, value in new_lap.items() if key != "lap"
        ):
            return False
    return sum(before.values()) <= sum(after.values())


def prepare(root: Path, tasks: list[dict], stage: bool = False) -> list[Path]:
    if not tasks:
        return []
    if stage and subprocess.check_output(["git", "status", "--porcelain"], cwd=root, text=True).strip():
        raise ValueError("Publishing requires a clean checkout.")
    with tempfile.TemporaryDirectory(prefix="f1-auto-update-") as directory:
        scratch = Path(directory)
        shutil.copy2(root / "update-gp.ps1", scratch)
        for code in ("app", "scripts"):
            shutil.copytree(root / "backend" / code, scratch / "backend" / code,
                            ignore=shutil.ignore_patterns("__pycache__"))
        changes = []
        for year in sorted({int(task["race"]["season"]) for task in tasks}):
            season_tasks = [task for task in tasks if int(task["race"]["season"]) == year]
            original = season_path(root, year)
            candidate = season_path(scratch, year)
            candidate.parent.mkdir(parents=True, exist_ok=True)
            before = load_json(original)
            if original.exists():
                shutil.copy2(original, candidate)
            refresh = [task for task in season_tasks if task["refresh"]]
            if refresh:
                run_updater(scratch, year, int(refresh[0]["race"]["round"]), "None", refresh=True)
                data = load_json(candidate)
                check_season(before, data, year, refresh)
                if data != before:
                    changes.append(candidate)
            elif not before:
                continue
            for task in season_tasks:
                race = task["race"]
                number = int(race["round"])
                for kind, timing in task["timing"].items():
                    current = cache_path(scratch, year, number, kind)
                    try:
                        if not timing_available(race, kind, timing):
                            print(f"{year} round {number} {kind}: awaiting archived lap data.")
                            continue
                        run_updater(scratch, year, number, kind.title(), refresh=False)
                        payload = load_json(current)
                        if not positions_valid(payload, year, number, kind, timing):
                            print(f"{year} round {number} {kind}: generated timing is incomplete.")
                            continue
                        previous = load_json(cache_path(root, year, number, kind))
                        if not keeps_timing(previous, payload):
                            print(f"{year} round {number} {kind}: keeping the published timing coverage.")
                            continue
                        if payload != previous:
                            changes.append(current)
                    except (OSError, ValueError, subprocess.SubprocessError) as exc:
                        print(f"{year} round {number} {kind}: timing refresh deferred ({exc}).")
        paths = [candidate.relative_to(scratch) for candidate in changes]
        for relative in paths:
            print(f"Validated change: {relative.as_posix()}")
            if stage:
                target = root / relative
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(scratch / relative, target)
        if stage and paths:
            subprocess.run(["git", "add", "--", *[path.as_posix() for path in paths]], cwd=root, check=True)
        if not paths:
            print("No meaningful generated data changes.")
        return paths


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("step", choices=("plan", "prepare", "dry-run"))
    parser.add_argument("--season", type=int, default=os.environ.get("F1_SEASON") or None)
    parser.add_argument("--round", type=int, default=os.environ.get("F1_ROUND") or None)
    parser.add_argument("--cadence", choices=("fast", "slow", "manual"), default="manual")
    parser.add_argument("--plan-file", type=Path)
    parser.add_argument("--stage", action="store_true", help="Copy and stage validated output in a clean checkout.")
    args = parser.parse_args()
    if args.stage and args.step != "prepare":
        parser.error("--stage is only available with prepare")
    if args.step in {"plan", "prepare"} and args.plan_file is None:
        parser.error("--plan-file is required")
    if args.season is not None and not 2021 <= args.season <= 9999:
        parser.error("--season must be between 2021 and 9999")
    if args.round is not None and not 1 <= args.round <= 99:
        parser.error("--round must be between 1 and 99")
    if args.step == "prepare":
        prepare(ROOT, load_json(args.plan_file)["tasks"], args.stage)
        return
    now = datetime.now(timezone.utc)
    season = args.season or (now.year if args.round is not None else None)
    tasks = plan_updates(ROOT, now, season, args.round, args.cadence)
    if args.step == "dry-run":
        prepare(ROOT, tasks)
        return
    args.plan_file.write_text(json.dumps({"tasks": tasks}), encoding="utf-8")
    if output := os.environ.get("GITHUB_OUTPUT"):
        with Path(output).open("a", encoding="utf-8") as stream:
            print(f"ready={'true' if tasks else 'false'}", file=stream)


if __name__ == "__main__":
    main()
