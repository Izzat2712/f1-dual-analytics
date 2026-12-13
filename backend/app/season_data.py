from __future__ import annotations

import json
import math
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import urlopen

from .core.rate_limit import RateLimit


BASE = "https://api.jolpi.ca/ergast/f1"
DATA_DIR = Path(__file__).resolve().parents[1] / "data"
POSITIONS_CACHE_VERSION = 15
SUPPORTED_SEASONS = sorted(
    set(range(2021, 2027))
    | {int(path.stem.removeprefix("season_")) for path in DATA_DIR.glob("season_[0-9][0-9][0-9][0-9].json")}
)
JOLPICA_RATE_LIMIT = RateLimit(0.3, 500, 3600)

PRESEASON_2026_DRIVER_STANDINGS = [
    {"driver": "Alexander Albon", "team": "Williams"},
    {"driver": "Fernando Alonso", "team": "Aston Martin"},
    {"driver": "Kimi Antonelli", "team": "Mercedes"},
    {"driver": "Oliver Bearman", "team": "Haas F1 Team"},
    {"driver": "Gabriel Bortoleto", "team": "Audi"},
    {"driver": "Valtteri Bottas", "team": "Cadillac"},
    {"driver": "Franco Colapinto", "team": "Alpine F1 Team"},
    {"driver": "Pierre Gasly", "team": "Alpine F1 Team"},
    {"driver": "Isack Hadjar", "team": "Red Bull"},
    {"driver": "Lewis Hamilton", "team": "Ferrari"},
    {"driver": "Nico Hulkenberg", "team": "Audi"},
    {"driver": "Liam Lawson", "team": "RB F1 Team"},
    {"driver": "Charles Leclerc", "team": "Ferrari"},
    {"driver": "Arvid Lindblad", "team": "RB F1 Team"},
    {"driver": "Lando Norris", "team": "McLaren"},
    {"driver": "Esteban Ocon", "team": "Haas F1 Team"},
    {"driver": "Sergio Perez", "team": "Cadillac"},
    {"driver": "Oscar Piastri", "team": "McLaren"},
    {"driver": "George Russell", "team": "Mercedes"},
    {"driver": "Carlos Sainz", "team": "Williams"},
    {"driver": "Lance Stroll", "team": "Aston Martin"},
    {"driver": "Max Verstappen", "team": "Red Bull"},
]

PRESEASON_2026_CONSTRUCTOR_STANDINGS = [
    "McLaren",
    "Ferrari",
    "Mercedes",
    "Red Bull",
    "Aston Martin",
    "Williams",
    "RB F1 Team",
    "Haas F1 Team",
    "Audi",
    "Alpine F1 Team",
    "Cadillac",
]

POWER_UNIT_MAPS: dict[int, dict[str, str]] = {
    2021: {
        "Mercedes": "Mercedes",
        "McLaren": "Mercedes",
        "Aston Martin": "Mercedes",
        "Williams": "Mercedes",
        "Red Bull": "Honda",
        "AlphaTauri": "Honda",
        "Ferrari": "Ferrari",
        "Alfa Romeo": "Ferrari",
        "Haas F1 Team": "Ferrari",
        "Alpine F1 Team": "Renault",
    },
    2022: {
        "Mercedes": "Mercedes",
        "McLaren": "Mercedes",
        "Aston Martin": "Mercedes",
        "Williams": "Mercedes",
        "Red Bull": "Honda RBPT",
        "AlphaTauri": "Honda RBPT",
        "Ferrari": "Ferrari",
        "Alfa Romeo": "Ferrari",
        "Haas F1 Team": "Ferrari",
        "Alpine F1 Team": "Renault",
    },
    2023: {
        "Mercedes": "Mercedes",
        "McLaren": "Mercedes",
        "Aston Martin": "Mercedes",
        "Williams": "Mercedes",
        "Red Bull": "Honda RBPT",
        "AlphaTauri": "Honda RBPT",
        "Ferrari": "Ferrari",
        "Alfa Romeo": "Ferrari",
        "Haas F1 Team": "Ferrari",
        "Alpine F1 Team": "Renault",
    },
    2024: {
        "Mercedes": "Mercedes",
        "McLaren": "Mercedes",
        "Aston Martin": "Mercedes",
        "Williams": "Mercedes",
        "Red Bull": "Honda RBPT",
        "RB F1 Team": "Honda RBPT",
        "Ferrari": "Ferrari",
        "Sauber": "Ferrari",
        "Haas F1 Team": "Ferrari",
        "Alpine F1 Team": "Renault",
    },
    2025: {
        "Mercedes": "Mercedes",
        "McLaren": "Mercedes",
        "Aston Martin": "Mercedes",
        "Williams": "Mercedes",
        "Red Bull": "Honda RBPT",
        "RB F1 Team": "Honda RBPT",
        "Ferrari": "Ferrari",
        "Sauber": "Ferrari",
        "Haas F1 Team": "Ferrari",
        "Alpine F1 Team": "Renault",
    },
    2026: {
        "Mercedes": "Mercedes",
        "McLaren": "Mercedes",
        "Williams": "Mercedes",
        "Ferrari": "Ferrari",
        "Haas F1 Team": "Ferrari",
        "Cadillac": "Ferrari",
        "Red Bull": "Red Bull Ford",
        "RB F1 Team": "Red Bull Ford",
        "Aston Martin": "Honda",
        "Audi": "Audi",
        "Alpine F1 Team": "Mercedes",
    },
}


def fetch(path: str, **query: str | int) -> dict:
    qs = f"?{urlencode(query)}" if query else ""
    url = f"{BASE}/{path}{qs}"
    for attempt in range(5):
        JOLPICA_RATE_LIMIT.acquire(time.monotonic() + 60)
        try:
            with urlopen(url, timeout=15) as response:
                return json.load(response)
        except HTTPError as exc:
            if exc.code not in {429, 500, 502, 503, 504}:
                raise
            header = exc.headers.get("Retry-After") if exc.headers else None
            delay = retry_delay(header, attempt)
            if exc.code == 429 or header:
                JOLPICA_RATE_LIMIT.defer(delay)
            if delay > 60 or attempt == 4:
                raise
        except (URLError, TimeoutError, json.JSONDecodeError):
            if attempt == 4:
                raise
            delay = retry_delay(None, attempt)
        time.sleep(delay)


def retry_delay(header: str | None, attempt: int) -> float:
    delay = 2 ** (attempt + 1)
    if not header:
        return delay
    try:
        seconds = float(header)
        return max(delay, seconds) if math.isfinite(seconds) else delay
    except ValueError:
        try:
            until = parsedate_to_datetime(header)
            if until.tzinfo is None:
                until = until.replace(tzinfo=timezone.utc)
            return max(delay, (until - datetime.now(timezone.utc)).total_seconds())
        except (TypeError, ValueError, OverflowError):
            return delay


def map_driver(driver: dict) -> str:
    return f"{driver['givenName']} {driver['familyName']}"


def parse_int(value: object, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def format_result_time(result: dict) -> str:
    time_payload = result.get("Time", {})
    if time_payload.get("time"):
        return time_payload["time"]
    if time_payload.get("millis"):
        return f"+{time_payload['millis']}"

    status = result.get("status")
    if status == "Did not start":
        return "DNS"
    if status == "Retired":
        return "DNF"
    return status or "N/A"


def normalize_constructor_name(season: int, constructor_name: str | None) -> str | None:
    if not constructor_name:
        return constructor_name
    normalized = str(constructor_name).strip()
    lowered = normalized.lower()
    if season >= 2026 and constructor_name in {"Sauber", "Kick Sauber"}:
        return "Audi"
    if "cadillac" in lowered:
        return "Cadillac"
    return normalized


def power_unit_for_team(season: int, team_name: str | None) -> str | None:
    normalized_team = normalize_constructor_name(season, team_name)
    if not normalized_team:
        return None
    return POWER_UNIT_MAPS.get(season, {}).get(normalized_team)


def season_file(season: int) -> Path:
    return DATA_DIR / f"season_{season}.json"


QUALIFYING_TIME_FALLBACKS = {
    # Jolpica published the classification with blank lap times.
    # https://www.formula1.com/en/results/2026/races/1301/qatar/qualifying
    (2026, 22): {
        "russell": ("1:22.557", "1:22.079", "1:21.695"),
        "antonelli": ("1:22.708", "1:22.373", "1:21.823"),
        "norris": ("1:22.993", "1:22.540", "1:22.175"),
        "piastri": ("1:23.165", "1:22.615", "1:22.245"),
        "hadjar": ("1:22.858", "1:22.344", "1:22.291"),
        "max_verstappen": ("1:22.833", "1:22.435", "1:22.332"),
        "leclerc": ("1:23.369", "1:23.005", "1:22.955"),
        "arvid_lindblad": ("1:23.438", "1:23.071", "1:23.032"),
        "hamilton": ("1:23.550", "1:23.118", "1:23.108"),
        "lawson": ("1:24.100", "1:23.127", "1:23.134"),
        "bearman": ("1:23.819", "1:23.367", None),
        "gasly": ("1:23.675", "1:23.568", None),
        "bortoleto": ("1:23.985", "1:23.654", None),
        "colapinto": ("1:24.274", "1:23.659", None),
        "rafael_camara": ("1:24.026", "1:23.863", None),
        "hulkenberg": ("1:23.867", "1:23.899", None),
        "sainz": ("1:24.370", None, None),
        "albon": ("1:24.552", None, None),
        "alonso": ("1:24.710", None, None),
        "stroll": ("1:25.250", None, None),
        "bottas": ("1:25.363", None, None),
        "perez": ("1:25.799", None, None),
    },
}


def fill_missing_qualifying_times(season: int, round_no: int, quali: dict | None) -> None:
    times_by_driver = QUALIFYING_TIME_FALLBACKS.get((season, round_no), {})
    if not times_by_driver:
        return

    for row in (quali or {}).get("QualifyingResults", []):
        times = times_by_driver.get(row["Driver"].get("driverId"))
        if times:
            for session, lap_time in zip(("Q1", "Q2", "Q3"), times):
                if lap_time and not row.get(session):
                    row[session] = lap_time


def extract_round_summary(season: int, race: dict, quali: dict | None, sprint: dict | None) -> dict:
    race_results = race.get("Results", [])
    race_winner = race_results[0] if race_results else {}
    fastest_lap = None
    for item in race_results:
        if item.get("FastestLap", {}).get("rank") == "1":
            fastest_lap = item
            break

    quali_results = (quali or {}).get("QualifyingResults", [])
    sprint_results = (sprint or {}).get("SprintResults", [])

    return {
        "round": int(race["round"]),
        "race_name": race["raceName"],
        "date": race.get("date"),
        "circuit": race.get("Circuit", {}).get("circuitName"),
        "country": race.get("Circuit", {}).get("Location", {}).get("country"),
        "winner": map_driver(race_winner.get("Driver", {})) if race_winner else None,
        "winner_team": normalize_constructor_name(season, race_winner.get("Constructor", {}).get("name")),
        "pole": map_driver(quali_results[0]["Driver"]) if quali_results else None,
        "pole_time": quali_results[0].get("Q3") if quali_results else None,
        "fastest_lap_driver": map_driver(fastest_lap.get("Driver", {})) if fastest_lap else None,
        "fastest_lap_time": (fastest_lap or {}).get("FastestLap", {}).get("Time", {}).get("time"),
        "had_sprint": len(sprint_results) > 0,
    }


def validate_dataset(data: dict) -> None:
    standings = {row["driver"]: float(row["points"]) for row in data.get("driver_standings", [])}
    points_progression = data.get("points_progression", [])
    # Pre-season snapshots can exist with only schedule data and no standings yet.
    if not standings:
        return
    if not points_progression:
        raise RuntimeError("Season dataset has no points progression.")

    final_row = points_progression[-1]
    mismatched = [
        name for name, pts in standings.items()
        if abs(float(final_row.get(name, 0.0)) - pts) > 1e-6
    ]
    if mismatched:
        raise RuntimeError("Season dataset is inconsistent (progression != standings).")


def latest_driver_team_map(data: dict) -> dict[str, str]:
    latest_team: dict[str, str] = {}
    for round_payload in data.get("rounds", []):
        for section in ("results", "sprint", "qualifying", "sprint_qualifying"):
            for row in round_payload.get(section, []):
                driver = row.get("driver")
                team = row.get("team")
                if driver and team:
                    latest_team[driver] = team
    return latest_team


def align_driver_standings_teams(data: dict) -> bool:
    latest_team = latest_driver_team_map(data)
    changed = False
    for row in data.get("driver_standings", []):
        driver = row.get("driver")
        if not driver:
            continue
        mapped = latest_team.get(driver)
        if mapped and row.get("team") != mapped:
            row["team"] = mapped
            changed = True
    return changed


def compute_podium_counts_from_rounds(data: dict) -> tuple[dict[str, int], dict[str, int]]:
    driver_podiums: dict[str, int] = {}
    constructor_podiums: dict[str, int] = {}
    for round_payload in data.get("rounds", []):
        for row in round_payload.get("results", []):
            try:
                position = int(row.get("position"))
            except (TypeError, ValueError):
                continue
            if position < 1 or position > 3:
                continue
            driver = row.get("driver")
            team = row.get("team")
            if driver:
                driver_podiums[driver] = driver_podiums.get(driver, 0) + 1
            if team:
                constructor_podiums[team] = constructor_podiums.get(team, 0) + 1
    return driver_podiums, constructor_podiums


def ensure_standings_podiums(data: dict) -> bool:
    driver_podiums, constructor_podiums = compute_podium_counts_from_rounds(data)
    changed = False

    for row in data.get("driver_standings", []):
        driver = row.get("driver")
        podiums = int(driver_podiums.get(driver, 0))
        if row.get("podiums") != podiums:
            row["podiums"] = podiums
            changed = True

    for row in data.get("constructor_standings", []):
        team = row.get("team")
        podiums = int(constructor_podiums.get(team, 0))
        if row.get("podiums") != podiums:
            row["podiums"] = podiums
            changed = True

    return changed


def ensure_preseason_standings(data: dict) -> bool:
    season = int(data.get("season", 0) or 0)
    if season != 2026:
        return False
    if data.get("driver_standings") and data.get("constructor_standings"):
        return False

    changed = False
    if not data.get("driver_standings"):
        data["driver_standings"] = [
            {
                "position": idx,
                "driver": item["driver"],
                "team": item["team"],
                "points": 0.0,
                "wins": 0,
                "podiums": 0,
            }
            for idx, item in enumerate(PRESEASON_2026_DRIVER_STANDINGS, start=1)
        ]
        changed = True

    if not data.get("constructor_standings"):
        data["constructor_standings"] = [
            {
                "position": idx,
                "team": team,
                "points": 0.0,
                "wins": 0,
                "podiums": 0,
            }
            for idx, team in enumerate(PRESEASON_2026_CONSTRUCTOR_STANDINGS, start=1)
        ]
        changed = True

    if not data.get("progression_drivers"):
        data["progression_drivers"] = [item["driver"] for item in PRESEASON_2026_DRIVER_STANDINGS]
        changed = True

    if not data.get("progression_constructors"):
        data["progression_constructors"] = PRESEASON_2026_CONSTRUCTOR_STANDINGS.copy()
        changed = True

    for row in data.get("points_progression", []):
        for driver in data.get("progression_drivers", []):
            row.setdefault(driver, 0.0)

    for row in data.get("constructor_points_progression", []):
        for team in data.get("progression_constructors", []):
            row.setdefault(team, 0.0)

    return changed


def ensure_power_unit_data(data: dict) -> bool:
    season = int(data.get("season", 0) or 0)
    constructor_rows = data.get("constructor_standings", []) or []
    progression_constructors = data.get("progression_constructors", []) or [
        row.get("team") for row in constructor_rows if row.get("team")
    ]
    constructor_progression = data.get("constructor_points_progression", []) or []

    constructor_power_units = []
    current_totals: dict[str, float] = {}
    for row in constructor_rows:
        team = row.get("team")
        power_unit = power_unit_for_team(season, team)
        if not team or not power_unit:
            continue
        constructor_power_units.append({"team": team, "power_unit": power_unit})
        current_totals[power_unit] = round(current_totals.get(power_unit, 0.0) + float(row.get("points", 0.0) or 0.0), 1)

    power_unit_points_progression = []
    for row in constructor_progression:
        power_unit_row = {"round": parse_int(row.get("round"))}
        aggregated: dict[str, float] = {}
        for team in progression_constructors:
            power_unit = power_unit_for_team(season, team)
            if not power_unit:
                continue
            points = float(row.get(team, 0.0) or 0.0)
            aggregated[power_unit] = round(aggregated.get(power_unit, 0.0) + points, 1)
        for power_unit, points in aggregated.items():
            power_unit_row[power_unit] = points
        power_unit_points_progression.append(power_unit_row)

    progression_power_units = sorted(
        current_totals,
        key=lambda item: (-current_totals[item], item),
    )

    if not progression_power_units:
        seen_power_units: set[str] = set()
        for team in progression_constructors:
            power_unit = power_unit_for_team(season, team)
            if not power_unit or power_unit in seen_power_units:
                continue
            seen_power_units.add(power_unit)
            progression_power_units.append(power_unit)

    for row in power_unit_points_progression:
        for power_unit in progression_power_units:
            row.setdefault(power_unit, 0.0)

    power_unit_standings = [
        {
            "position": idx,
            "power_unit": power_unit,
            "points": round(current_totals.get(power_unit, 0.0), 1),
            "teams": [item["team"] for item in constructor_power_units if item["power_unit"] == power_unit],
        }
        for idx, power_unit in enumerate(progression_power_units, start=1)
    ]

    changed = False
    if data.get("constructor_power_units") != constructor_power_units:
        data["constructor_power_units"] = constructor_power_units
        changed = True
    if data.get("progression_power_units") != progression_power_units:
        data["progression_power_units"] = progression_power_units
        changed = True
    if data.get("power_unit_points_progression") != power_unit_points_progression:
        data["power_unit_points_progression"] = power_unit_points_progression
        changed = True
    if data.get("power_unit_standings") != power_unit_standings:
        data["power_unit_standings"] = power_unit_standings
        changed = True
    return changed


def classification_rows(season: int, kind: str, race: dict) -> list[dict]:
    fields = {"race": "Results", "qualifying": "QualifyingResults", "sprint": "SprintResults"}
    rows = []
    for item in race.get(fields[kind], []):
        row = {
            "position": parse_int(item.get("position")),
            "driver": map_driver(item["Driver"]),
            "team": normalize_constructor_name(season, item["Constructor"]["name"]),
        }
        if kind == "race":
            row.update(time=format_result_time(item), points=float(item["points"]),
                       grid=parse_int(item.get("grid")), status=item["status"])
        elif kind == "sprint":
            row.update(points=float(item["points"]), time=item.get("Time", {}).get("time"))
        else:
            row.update(q1=item.get("Q1"), q2=item.get("Q2"), q3=item.get("Q3"))
        rows.append(row)
    return rows


def build_season_dataset(season: int) -> dict:
    schedule_raw = fetch(f"{season}.json", limit=100)
    races = schedule_raw["MRData"]["RaceTable"]["Races"]

    driver_standings_raw = fetch(f"{season}/driverStandings.json")
    constructor_standings_raw = fetch(f"{season}/constructorStandings.json")

    final_driver_lists = driver_standings_raw["MRData"]["StandingsTable"]["StandingsLists"]
    final_constructor_lists = constructor_standings_raw["MRData"]["StandingsTable"]["StandingsLists"]

    final_driver_standings = final_driver_lists[-1]["DriverStandings"] if final_driver_lists else []
    final_constructor_standings = (
        final_constructor_lists[-1]["ConstructorStandings"] if final_constructor_lists else []
    )

    progression_drivers = [map_driver(item["Driver"]) for item in final_driver_standings]
    progression_constructors = [
        normalize_constructor_name(season, item["Constructor"]["name"]) for item in final_constructor_standings
    ]

    rounds: list[dict] = []
    points_progression: list[dict] = []
    constructor_points_progression: list[dict] = []
    cumulative_driver_points = {name: 0.0 for name in progression_drivers}
    cumulative_constructor_points = {name: 0.0 for name in progression_constructors}

    for race in races:
        round_no = int(race["round"])

        race_details = fetch(f"{season}/{round_no}/results.json")
        race_races = race_details["MRData"]["RaceTable"]["Races"]
        race_payload = race_races[0] if race_races else race

        quali_details = fetch(f"{season}/{round_no}/qualifying.json")
        quali_races = quali_details["MRData"]["RaceTable"]["Races"]
        quali_payload = quali_races[0] if quali_races else None
        fill_missing_qualifying_times(season, round_no, quali_payload)

        sprint_payload = None
        if season >= 2021 and "Sprint" in race:
            sprint_details = fetch(f"{season}/{round_no}/sprint.json")
            sprint_races = sprint_details["MRData"]["RaceTable"]["Races"]
            sprint_payload = sprint_races[0] if sprint_races else None

        round_summary = extract_round_summary(season, race_payload, quali_payload, sprint_payload)

        results = classification_rows(season, "race", race_payload)
        qualifying = classification_rows(season, "qualifying", quali_payload or {})
        sprint = classification_rows(season, "sprint", sprint_payload or {})
        for row in results + sprint:
            if row["driver"] in cumulative_driver_points:
                cumulative_driver_points[row["driver"]] += row["points"]
            if row["team"] in cumulative_constructor_points:
                cumulative_constructor_points[row["team"]] += row["points"]

        sprint_qualifying = []
        if sprint_payload:
            sprint_rows = sprint_payload.get("SprintResults", [])
            # Jolpica doesn't expose a separate sprint-qualifying endpoint.
            # Derive sprint-qualifying order from sprint starting grid.
            sprint_qualifying = sorted(
                [
                    {
                        "position": parse_int(s.get("grid", 0)),
                        "driver": map_driver(s["Driver"]),
                        "team": normalize_constructor_name(season, s["Constructor"]["name"]),
                        "sq1": None,
                        "sq2": None,
                        "sq3": None,
                    }
                    for s in sprint_rows
                ],
                key=lambda x: x["position"],
            )

        rounds.append(
            {
                "round": round_no,
                "race": race_payload["raceName"],
                "date": race_payload.get("date"),
                "track": {
                    "name": race_payload["Circuit"]["circuitName"],
                    "country": race_payload["Circuit"]["Location"]["country"],
                    "locality": race_payload["Circuit"]["Location"]["locality"],
                },
                "results": results,
                "sprint_qualifying": sprint_qualifying,
                "sprint": sprint,
                "qualifying": qualifying,
                "practice": {
                    "fp1_best": "Data unavailable from Ergast endpoint",
                    "fp2_best": "Data unavailable from Ergast endpoint",
                    "fp3_best": "Data unavailable from Ergast endpoint",
                },
                "summary": round_summary,
            }
        )

        row = {"round": round_no}
        for name in progression_drivers:
            row[name] = round(cumulative_driver_points.get(name, 0.0), 1)
        points_progression.append(row)

        constructor_row = {"round": round_no}
        for name in progression_constructors:
            constructor_row[name] = round(cumulative_constructor_points.get(name, 0.0), 1)
        constructor_points_progression.append(constructor_row)

    data = {
        "season": season,
        "generated_from": "https://api.jolpi.ca/ergast/f1",
        "driver_standings": [
            {
                "position": parse_int(item.get("position")),
                "driver": map_driver(item["Driver"]),
                "points": float(item["points"]),
                "wins": parse_int(item.get("wins")),
                "team": normalize_constructor_name(season, item["Constructors"][0]["name"]),
            }
            for item in final_driver_standings
        ],
        "constructor_standings": [
            {
                "position": parse_int(item.get("position")),
                "team": normalize_constructor_name(season, item["Constructor"]["name"]),
                "points": float(item["points"]),
                "wins": parse_int(item.get("wins")),
            }
            for item in final_constructor_standings
        ],
        "progression_drivers": progression_drivers,
        "points_progression": points_progression,
        "progression_constructors": progression_constructors,
        "constructor_points_progression": constructor_points_progression,
        "rounds_summary": [r["summary"] for r in rounds],
        "rounds": rounds,
    }
    ensure_preseason_standings(data)
    ensure_power_unit_data(data)
    align_driver_standings_teams(data)
    ensure_standings_podiums(data)
    validate_dataset(data)
    return data


def _read_normalized_season(target: Path) -> tuple[dict, bool]:
    data = json.loads(target.read_text(encoding="utf-8"))
    changed = ensure_preseason_standings(data)
    changed = ensure_power_unit_data(data) or changed
    changed = align_driver_standings_teams(data) or changed
    changed = ensure_standings_podiums(data) or changed
    validate_dataset(data)
    return data, changed


def read_season_snapshot(season: int) -> dict:
    data, _ = _read_normalized_season(season_file(season))
    return data


def load_or_build_season(season: int, force_refresh: bool = False) -> dict:
    if not 2021 <= season <= 9999:
        raise RuntimeError(f"Season {season} is outside the supported range.")

    target = season_file(season)
    if target.exists() and not force_refresh:
        data, changed = _read_normalized_season(target)
        if changed:
            target.write_text(json.dumps(data, indent=2), encoding="utf-8")
        return data

    data = build_season_dataset(season)
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(data, indent=2), encoding="utf-8")
    return data
