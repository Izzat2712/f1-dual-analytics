"""Select one exact provider session and enrich its recorded pit visits from cached context."""

from collections import Counter, defaultdict
from hashlib import sha256

from ..analytics.drivers import canonical_driver_name, map_live_driver, normalize_driver_name_key
from ..analytics.pit_stops import analyze_pit_stops
from ..analytics.race_control import parse_timestamp, positive_number
from ..core import cache
from ..providers import jolpica, openf1
from ..providers.transport import ProviderError, request_scope
from ..season_data import normalize_constructor_name
from .seasons import get_round_payload


def _openf1_identities(season, session_key, official):
    by_number = defaultdict(set)
    by_name = {normalize_driver_name_key(row["driver"]): row for row in official if row.get("driver")}
    try:
        rows = openf1.fetch_openf1("drivers", session_key=session_key)
    except ProviderError:
        return {}
    for row in rows:
        number = positive_number(row.get("driver_number"))
        name = canonical_driver_name(season, row.get("full_name"))
        if not number or not name or str(row.get("session_key", session_key)) != str(session_key):
            continue
        result = by_name.get(normalize_driver_name_key(name), {})
        team = normalize_constructor_name(season, row.get("team_name"))
        by_number[number].add((result.get("driver", name), result.get("team") or team or None))
    identities = {}
    for number, choices in by_number.items():
        names = {name for name, _ in choices}
        if len(names) == 1:
            teams = {team for _, team in choices if team}
            identities[number] = (next(iter(names)), next(iter(teams)) if len(teams) == 1 else None, number)
    return identities


def _jolpica_identities(season, rows):
    identities = {}
    for row in rows:
        driver = row.get("Driver", {})
        if driver.get("driverId") and driver.get("givenName") and driver.get("familyName"):
            identities[driver["driverId"]] = (
                map_live_driver(season, driver),
                normalize_constructor_name(season, row.get("Constructor", {}).get("name")) or None,
                positive_number(row.get("number")) or positive_number(driver.get("permanentNumber")),
            )
    return identities


def _load(season, round_no, event, session):
    source, session_key, complete = "unavailable", None, True
    records, identities = [], {}
    diagnostics = {}
    official = event.get("sprint" if session == "sprint" else "results") or []
    try:
        selected = openf1.pick_openf1_session(season, event, session.title())
        session_key = positive_number(selected.get("session_key")) if selected else None
        if session_key:
            records = openf1.load_pit_observations(session_key)
    except ProviderError as exc:
        diagnostics["openf1"] = exc.reason
    if records:
        source = "openf1"
        identities = _openf1_identities(season, session_key, official)
    elif session == "race":
        records, complete = jolpica.load_pit_observations(season, round_no)
        if records:
            source, session_key = "jolpica", None
            identities = _jolpica_identities(season, jolpica.load_official_results_rows(season, round_no, session))

    stops = []
    occurrences = Counter()
    ordered = sorted(records, key=lambda row: (
        row["lap"] is None, row["lap"] or 0, row["timestamp"] is None, row["timestamp"] or "",
        row["sequence"] or 0, str(row["provider_driver"]),
    ))
    for row in ordered:
        key = row["provider_driver"]
        reference = repr(tuple(row.values()))
        occurrences[reference] += 1
        stop_id = sha256(f"{reference}:{occurrences[reference]}".encode()).hexdigest()[:16]
        driver, team, number = identities.get(key, (f"Car {key}" if source == "openf1" else str(key), None,
                                                     key if source == "openf1" else None))
        stops.append({
            **row, "id": f"{source}-{stop_id}", "source": source,
            "driver": driver, "team": team, "driver_number": number,
            "timestamp_kind": ("utc" if source == "openf1" else "clock") if row["timestamp"] else None,
            "driver_identified": key in identities,
            "tyres": None, "interruptions": [],
            **{metric: row[metric].copy() if row[metric] else None for metric in ("stationary", "lane")},
        })
    limitations = []
    if not stops:
        limitations.append("Recorded pit stops are unavailable for this session.")
    if stops and source == "jolpica":
        limitations.append("Jolpica pit-lane durations can include time under a red flag.")
    if stops and not complete:
        limitations.append("Only part of the recorded stop list was available.")
    if any(not stop["driver_identified"] for stop in stops):
        limitations.append("Some recorded stops lack a confirmed driver identity.")
    if any(not stop["team"] for stop in stops):
        limitations.append("Some recorded stops lack a confirmed constructor.")
    if any(not stop["driver_identified"] or not stop["team"] for stop in stops):
        complete = False
        if source == "openf1":
            openf1.shorten_driver_lookup_ttl(session_key)
        elif source == "jolpica":
            jolpica.shorten_race_results_ttl(season, round_no)
    return {
        "season": season, "round": round_no, "race": event.get("race"), "session": session,
        "source": source, **analyze_pit_stops(stops, source),
        "limitations": limitations, "diagnostics": {**diagnostics, "session_key": session_key, "complete": complete},
    }


def _context(payload, revision):
    if payload["source"] != "openf1":
        return payload
    session_key = payload["diagnostics"]["session_key"]
    season = payload["season"]
    control = cache.RACE_CONTROL_CACHE.get((season, payload["round"], payload["session"], revision, "openf1"))
    intervals = []
    for interval in control["interruptions"] if control else ():
        start = parse_timestamp(interval["start_timestamp"])
        end = parse_timestamp(interval["end_timestamp"])
        if start and end:
            intervals.append((start, end, interval))
    stints = defaultdict(set)
    for row in openf1.cached_session_rows("stints", session_key):
        number = positive_number(row.get("driver_number"))
        first, last = positive_number(row.get("lap_start")), positive_number(row.get("lap_end"))
        compound = str(row.get("compound") or "").upper()
        if number and first and last and first <= last and compound in {"SOFT", "MEDIUM", "HARD", "INTERMEDIATE", "WET"}:
            stints[number].add((first, last, compound))
    visits = Counter((s["provider_driver"], s["lap"]) for s in payload["stops"])
    enriched = []
    for stop in payload["stops"]:
        number, lap = stop["provider_driver"], stop["lap"]
        before = [s for s in stints[number] if lap and s[0] <= lap <= s[1]]
        after = [s for s in stints[number] if lap and s[0] <= lap + 1 <= s[1]]
        tyre = None
        if visits[number, lap] == 1 and len(before) == len(after) == 1 and before[0][1] == lap and after[0][0] == lap + 1:
            tyre = {"before": before[0][2], "after": after[0][2], "stint_end_lap": lap,
                    "next_stint_start_lap": lap + 1, "source": "openf1"}
        timestamp = parse_timestamp(stop["timestamp"])
        interruptions = [{"kind": i["kind"], "event_id": i["start_event_id"], "source": "openf1"}
                         for start, end, i in intervals if timestamp and start <= timestamp < end]
        enriched.append({**stop, "tyres": tyre, "interruptions": interruptions})
    return {**payload, "stops": enriched}


def build_pit_stops(season, round_no, session):
    with request_scope(season) as revision:
        event = get_round_payload(season, round_no)
        store = cache.PIT_STOPS_CACHE
        payload = store.load(
            (season, round_no, session, revision),
            lambda: _load(season, round_no, event, session),
            ttl_for=lambda data: cache.available_ttl(
                data["stops"] and data["diagnostics"]["complete"], store.ttl),
        )
        return _context(payload, revision)
