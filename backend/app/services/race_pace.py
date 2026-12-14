"""Prepare one coherent session of timing, independent of the requested pace policy."""

from collections import defaultdict
from math import isfinite

from fastapi import HTTPException

from ..analytics.drivers import canonical_driver_name, map_live_driver, normalize_driver_name_key
from ..analytics.eligibility import POLICY_VERSION, LapObservation, evaluate_laps
from ..analytics.race_pace import analyze_session, compare_drivers
from ..analytics.session_insights import SPEED_POINTS, analyze_insights, has_measurements
from ..core import cache
from ..providers import jolpica, openf1
from ..providers.transport import ProviderError, request_scope
from ..season_data import normalize_constructor_name
from . import historical
from .seasons import get_round_payload


def _number(value):
    try:
        number = int(str(value))
    except ValueError:
        return None
    return number if number > 0 else None


def _duration(value):
    if isinstance(value, bool):
        return None
    try:
        us = float(value) * 1_000_000
    except (TypeError, ValueError):
        return None
    return round(us) if isfinite(us) else None


def provider_lap(raw, lap, session):
    point = LapObservation(lap=lap, session_kind=session, lap_us=_duration(raw.get("lap_duration")))
    for field in ("pit_in", "pit_out", "accurate", "deleted", "generated", "reconstructed", "valid"):
        flag = raw.get(field, raw.get(f"is_{field}_lap"))
        if type(flag) is bool:
            point[field] = flag
    if isinstance(raw.get("track_status"), list) and all(isinstance(s, str) for s in raw["track_status"]):
        point["track_status"] = raw["track_status"]
    if raw.get("conditions") in ("wet", "dry"):
        point["conditions"] = raw["conditions"]
    return point


def _speed(value):
    if isinstance(value, bool):
        return None
    try:
        speed = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return speed if isfinite(speed) and speed > 0 else None


def _identity(season, name):
    return normalize_driver_name_key(canonical_driver_name(season, name))


def _roster(season, rows):
    return {_identity(season, row["driver"]): {
        "driver": row["driver"], "team": row.get("team"), "laps": [],
    } for row in rows if row.get("driver")}


def _local_entries(local, rows, season, session):
    entries = _roster(season, rows)
    for name, observed in local.observations(rows, include_generated=True).items():
        entry = entries[_identity(season, name)]
        for row in sorted(observed["laps"], key=lambda r: r["lap"]):
            lap = {**row, "session_kind": session, "quality_warnings": ["processed_historical_timing"]}
            for field in ("pit_in", "pit_out"):
                if row.get(field + "_us") is not None:
                    lap[field] = True
            entry["laps"].append(lap)
    return entries


def _open_entries(season, event, session, rows):
    selected = openf1.pick_openf1_session(season, event, session.title())
    if not selected:
        return {}
    key = _number(selected.get("session_key"))
    if not key:
        return {}

    def fetch(endpoint):
        data = openf1.fetch_openf1(endpoint, session_key=key, timeout_s=6, max_attempts=2)
        return [r for r in data if str(r.get("session_key", key)) == str(key)]

    entries = _roster(season, rows)
    by_number = defaultdict(set)
    by_name = defaultdict(set)
    for driver in fetch("drivers"):
        number = _number(driver.get("driver_number"))
        name = str(driver.get("full_name") or "").strip()
        if not number or not name:
            continue
        identity = _identity(season, name)
        by_number[number].add(identity)
        by_name[identity].add(number)
        if rows and identity not in entries:
            continue
        entries.setdefault(identity, {"driver": canonical_driver_name(season, name),
                                      "team": driver.get("team_name"), "laps": []})
    resolved = {}
    for number, names in by_number.items():
        if len(names) == 1:
            identity = next(iter(names))
            if identity in entries and len(by_name[identity]) == 1:
                resolved[number] = entries[identity]
                resolved[number].update(driver_number=number, session_key=key)
    if not resolved:
        return {}

    observations = {}
    starts = {}
    for raw in fetch("laps"):
        number, lap = _number(raw.get("driver_number")), _number(raw.get("lap_number"))
        if number not in resolved or not lap:
            continue
        point = provider_lap(raw, lap, session)
        # Conflicting duplicates cannot be resolved by response order.
        index = number, lap
        previous = observations.get(index, {})
        start = raw.get("date_start")
        starts[index] = start if not previous or starts[index] == start else None
        sectors = [_duration(raw.get(f"duration_sector_{i}")) for i in range(1, 4)]
        speeds = {key: _speed(raw.get(key + "_speed")) for key in SPEED_POINTS}
        if previous and {k: v for k, v in previous.items() if k not in ("sectors_us", "speeds_kmh")} != point:
            point = LapObservation(lap=lap, session_kind=session, lap_us=None, valid=False,
                                   quality_warnings=["conflicting_lap"])
        else:
            if previous:
                sectors = [a if a == b else None for a, b in zip(sectors, previous["sectors_us"])]
                speeds = {k: v if v == previous["speeds_kmh"][k] else None for k, v in speeds.items()}
            point.update(sectors_us=sectors, speeds_kmh=speeds)
        observations[index] = point
    if not observations:
        return {}

    for endpoint in ("pit", "stints"):
        try:
            metadata = openf1.load_pit_observations(key) if endpoint == "pit" else fetch(endpoint)
        except ProviderError:
            continue
        for row in metadata:
            number = row["provider_driver"] if endpoint == "pit" else _number(row.get("driver_number"))
            if number not in resolved:
                continue
            if endpoint == "pit":
                stop = row["lap"]
                if (number, stop) in observations:
                    observations[number, stop]["pit_in"] = True
            else:
                start, end = _number(row.get("lap_start")), _number(row.get("lap_end"))
                if start and end:
                    for (car, lap), point in observations.items():
                        if car == number and start <= lap <= end:
                            point.update(compound=row.get("compound"), stint=_number(row.get("stint_number")))
    for (number, lap), point in sorted(observations.items()):
        if starts[number, lap]:
            point["start_utc"] = starts[number, lap]
        resolved[number]["laps"].append(point)
    return entries


def _jolpica_entries(season, round_no, rows):
    entries = _roster(season, rows)
    names = {}
    for row in jolpica.load_official_results_rows(season, round_no, "race"):
        driver = row.get("Driver", {})
        if not all(driver.get(k) for k in ("driverId", "givenName", "familyName")):
            continue
        name = map_live_driver(season, driver)
        identity = _identity(season, name)
        if rows and identity not in entries:
            continue
        entries.setdefault(identity, {"driver": name, "laps": [],
                                      "team": normalize_constructor_name(season, row.get("Constructor", {}).get("name"))})
        names[driver["driverId"]] = identity
    if not names:
        return {}
    times, _ = jolpica.load_lap_times_by_driver(season, round_no, names, keep_missing=True)
    stops = jolpica.load_pit_laps_by_driver(season, round_no, names) if times else {}
    for identity, laps in times.items():
        for lap, duration in sorted(laps.items()):
            point = LapObservation(lap=lap, lap_us=_duration(duration), session_kind="race")
            if lap in stops.get(identity, ()):
                point["pit_in"] = True
            entries[identity]["laps"].append(point)
    return entries


def _candidate(season, round_no, session, provider, local):
    event = get_round_payload(season, round_no)
    rows = event.get("sprint" if session == "sprint" else "results") or []
    try:
        if local and provider == local.source:
            entries = _local_entries(local, rows, season, session)
        elif provider == "openf1":
            entries = _open_entries(season, event, session, rows)
        else:
            entries = _jolpica_entries(season, round_no, rows)
    except ProviderError:
        entries = {}
    laps = [lap for entry in entries.values() for lap in entry["laps"]]
    recorded = evaluate_laps(laps, "recorded")
    return {
        "source": provider if laps else "unavailable", "race": event.get("race"),
        "entries": list((entries if laps else _roster(season, rows)).values()),
        "recorded": recorded["included"], "measurements": has_measurements(laps, recorded["decisions"]),
        "generation": object(),
    }


def load_provider_session(key, provider, local):
    """Share normalized timing without falling through to an unrelated stint source."""
    return cache.RACE_LAPS_CACHE.load(
        (*key, provider), lambda: _candidate(*key[:3], provider, local),
        ttl_for=lambda item: cache.available_ttl(item["recorded"] or item["measurements"],
                                                 cache.RACE_LAPS_CACHE.ttl),
    )


def _load_session(season, round_no, session, local, key, *, insights=False):
    # Cache before choosing a source. A speed-only response can serve Insights
    # even when Race Pace has to continue to Jolpica for lap times.
    providers = [local.source, "openf1"] if local else ["openf1"]
    if session == "race" and not insights:
        providers.append("jolpica")

    fallback = None
    for provider in providers:
        data = load_provider_session(key, provider, local)
        if data["measurements" if insights else "recorded"]:
            return data
        if data["source"] != "unavailable" and not fallback:
            fallback = data
    return fallback or data


def build_session_insights(season, round_no, session, policy, conditions):
    if conditions and policy != "representative":
        raise HTTPException(400, "Conditions require representative pace.")
    with request_scope(season) as revision:
        local = historical.open_session(season, round_no, session)
        key = (season, round_no, session, revision, local and local.revision)
        dataset = _load_session(season, round_no, session, local, key, insights=True)
        analysis = cache.SESSION_INSIGHTS_CACHE.load(
            (*key, dataset["generation"], policy, POLICY_VERSION, conditions),
            lambda: analyze_insights(dataset["entries"], policy, conditions),
            ttl_for=lambda result: cache.available_ttl(
                result["availability"]["sectors"] or any(result["availability"]["speeds"].values()),
                cache.SESSION_INSIGHTS_CACHE.ttl),
        )
    return {
        "season": season, "round": round_no, "session": session, "race": dataset["race"],
        "source": dataset["source"], "historical_revision": local.revision if local and dataset["source"] == local.source else None,
        **analysis,
    }


def build_race_pace(season, round_no, session, policy, conditions, driver_a=None, driver_b=None):
    if conditions and policy != "representative":
        raise HTTPException(400, "Conditions require representative pace.")
    if (driver_a is None) != (driver_b is None):
        raise HTTPException(400, "Choose both drivers for a comparison.")
    with request_scope(season) as revision:
        local = historical.open_session(season, round_no, session)
        key = (season, round_no, session, revision, local and local.revision)
        dataset = _load_session(season, round_no, session, local, key)
        analysis = cache.RACE_PACE_CACHE.load(
            (*key, dataset["generation"], policy, POLICY_VERSION, conditions),
            lambda: analyze_session(dataset["entries"], policy, conditions),
            ttl_for=lambda result: cache.available_ttl(result["quality"]["included"], cache.RACE_PACE_CACHE.ttl),
        )
    pair = None
    if driver_a is not None:
        drivers = {_identity(season, d["driver"]): d for d in analysis["drivers"]}
        a, b = drivers.get(_identity(season, driver_a)), drivers.get(_identity(season, driver_b))
        if not a or not b:
            raise HTTPException(404, "Driver selection not found in this session.")
        if a is b:
            raise HTTPException(400, "Choose two different drivers.")
        pair = compare_drivers(a, b)
    return {
        "season": season, "round": round_no, "session": session, "race": dataset["race"],
        "source": dataset["source"], "historical_revision": local.revision if local and dataset["source"] == local.source else None,
        **analysis, "comparison": pair,
    }
