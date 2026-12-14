from __future__ import annotations

import numpy as np
from fastapi import HTTPException

from ..analytics.drivers import normalize_driver_label
from ..analytics.eligibility import POLICY_VERSION
from ..analytics.timing import expected_lap_count
from ..analytics.tyre_performance import analyze_performance, lap_window
from ..analytics.tyres import build_driver_strategy, safe_position
from ..core import cache
from ..providers import jolpica, openf1
from ..providers.transport import ProviderError, request_scope
from ..season_data import map_driver, normalize_constructor_name
from . import historical, race_control, race_pace
from .seasons import get_round_payload


def build_tyre_strategy(season: int, round_no: int, session_kind: str = "race", *,
                        performance=False, policy=None, conditions=None) -> dict:
    session = str(session_kind or "race").strip().lower()
    if session not in {"race", "sprint"}:
        session = "race"
    if conditions and policy != "clean_stint":
        raise HTTPException(400, "Conditions require Clean Stint.")
    with request_scope(season) as revision:
        local = historical.open_session(season, round_no, session)
        key = (season, round_no, session, revision, local and local.revision)

        def load():
            evidence = {}
            payload = _fetch_tyre_strategy(get_round_payload(season, round_no), season, round_no,
                                           session, local, evidence)
            return payload, evidence, object()

        strategy, evidence, generation = cache.TYRE_STRATEGY_CACHE.load(
            key, load,
            ttl_for=lambda item: cache.available_ttl(
                any(s["compound_source"] != "unknown" for d in item[0]["drivers"] for s in d["stints"]),
                cache.TYRE_STRATEGY_CACHE.ttl,
            ),
        )
        if not performance and not policy:
            return strategy

        policy = policy or "timing_only"
        dataset = {"entries": [], "generation": None}
        if strategy["drivers"]:
            dataset = race_pace.load_provider_session(key, strategy["source"], local)
        entries = {entry["driver"]: entry for entry in dataset["entries"]}
        control = {"availability": "not_requested", "interruptions": []}
        if any(lap_window(row) for entry in entries.values() for row in entry["laps"]):
            control = race_control.build_race_control(season, round_no, session)
        boundaries = tuple((i["start_event_id"], i["end_event_id"]) for i in control["interruptions"])
        store = cache.TYRE_PERFORMANCE_CACHE
        analysis = store.load(
            (*key, generation, dataset["generation"], control["availability"], boundaries,
             policy, POLICY_VERSION, conditions),
            lambda: analyze_performance(strategy, evidence, entries, control, policy, conditions),
            ttl_for=lambda data: cache.available_ttl(data["availability"]["pace"], store.ttl),
        )
        return {**strategy, "performance": analysis}


def _historical_strategy(local, rows, race, season, round_no, session):
    observations = local.observations(rows, include_stints=True)
    drivers = []
    for result in rows:
        driver = observations.get(result.get("driver"))
        if not driver or not driver["stints"]:
            continue
        laps = driver["laps"]
        times = {r["lap"]: r["lap_us"] / 1_000_000 for r in laps if r["lap_us"] is not None}
        bounds = {(r["first_lap"], r["last_lap"]): r for r in driver["stints"]}
        if not any(first <= n <= last for first, last in bounds for n in times):
            continue
        observed_end = max(r["lap"] for r in laps)
        if any(last > observed_end for _, last in bounds):
            continue
        pit_in = sorted(r["lap"] for r in laps if r["pit_in_us"] is not None)
        strategy = build_driver_strategy(
            result=result, team=None, total_laps=observed_end, official_completed_laps=0,
            lap_times=times, boundary_source=pit_in,
            raw_stints_all=[
                {"lap_start": first, "lap_end": last, "stint_number": row["stint"], "compound": row["compound"]}
                for (first, last), row in bounds.items()
            ],
        )
        if not strategy or not strategy["stints"]:
            continue
        strategy["pit_in_laps"] = pit_in
        strategy["pit_out_laps"] = sorted(r["lap"] for r in laps if r["pit_out_us"] is not None)
        for stint in strategy["stints"]:
            row = bounds.get((stint["start_lap"], stint["end_lap"]))
            stint["boundary_source"] = "derived"
            if row:
                stint.update({key: row[key] for key in ("fresh", "first_age_laps", "last_age_laps")})
                if stint["compound"] != "UNKNOWN":
                    stint["compound_source"] = local.source
        drivers.append(strategy)
    if not drivers:
        return None
    return {
        "season": season, "round": round_no, "session": session, "race": race,
        "total_laps": max(driver["completed_laps"] for driver in drivers),
        "drivers": drivers, "source": local.source, "historical_revision": local.revision,
        "notes": {
            "compound": f"{local.source} recorded compounds. UNKNOWN marks gaps. Stint bounds are derived from observed laps.",
            "metrics": "Observed pace trend includes traffic, pit and fuel effects. Pit crossings do not confirm tyre changes.",
        },
    }


def _fetch_tyre_strategy(round_payload, season, round_no, normalized_session, local, evidence):
    def _empty_tyre_strategy_payload() -> dict:
        return {
            "season": season,
            "round": round_no,
            "race": round_payload.get("race"),
            "session": normalized_session,
            "total_laps": 0,
            "drivers": [],
            "source": "unavailable",
            "notes": {
                "compound": "Real tyre compound history requires OpenF1 access. Set OPENF1_ACCESS_TOKEN to enable the OpenF1 stints endpoint.",
                "metrics": "Tyre strategy is hidden when OpenF1 is unavailable because Jolpica pit stops do not include actual compounds.",
            },
        }

    rows_source = round_payload.get("sprint") if normalized_session == "sprint" else round_payload.get("results")
    rows = sorted(rows_source or [], key=lambda item: safe_position(item.get("position")))
    if not rows:
        raw_rows = jolpica.load_official_results_rows(season, round_no, normalized_session)
        parsed_rows = []
        for item in raw_rows:
            driver_info = item.get("Driver", {})
            parsed_rows.append(
                {
                    "position": int(item.get("position", 999) or 999),
                    "driver": map_driver(driver_info) if driver_info else None,
                    "team": normalize_constructor_name(season, item.get("Constructor", {}).get("name")),
                    "status": item.get("status"),
                    "grid": int(item.get("grid", 0) or 0),
                }
            )
        rows = sorted([r for r in parsed_rows if r.get("driver")], key=lambda item: safe_position(item.get("position")))
    if not rows:
        try:
            rows = openf1.load_openf1_session_driver_rows(season, round_payload, normalized_session)
        except ProviderError:
            return _empty_tyre_strategy_payload()

    if local:
        observed = _historical_strategy(local, rows, round_payload.get("race"), season, round_no, normalized_session)
        if observed:
            return observed

    try:
        openf1_session_name = "Sprint" if normalized_session == "sprint" else "Race"
        openf1_session = openf1.pick_openf1_session(season, round_payload, openf1_session_name)
        if openf1_session and openf1_session.get("session_key"):
            session_key = int(openf1_session["session_key"])

            def session_rows(endpoint):
                return [r for r in openf1.fetch_openf1(endpoint, session_key=session_key)
                        if str(r.get("session_key", session_key)) == str(session_key)]

            openf1_drivers = session_rows("drivers")
            openf1_stints = session_rows("stints")
            openf1_laps = session_rows("laps")

            driver_number_by_name: dict[str, int] = {}
            driver_number_by_code: dict[str, int] = {}
            team_by_number: dict[int, str] = {}

            for item in openf1_drivers:
                number = item.get("driver_number")
                if number is None:
                    continue
                try:
                    driver_number = int(number)
                except (TypeError, ValueError):
                    continue
                full_name = str(item.get("full_name", "")).strip()
                acronym = str(item.get("name_acronym", "")).strip().upper()
                if full_name:
                    driver_number_by_name[normalize_driver_label(full_name)] = driver_number
                if acronym:
                    driver_number_by_code[acronym] = driver_number
                team_name = str(item.get("team_name", "")).strip()
                if team_name:
                    team_by_number[driver_number] = team_name

            laps_by_driver_number: dict[int, dict[int, float]] = {}
            max_lap_seen = 0
            for lap in openf1_laps:
                number = lap.get("driver_number")
                lap_no = lap.get("lap_number")
                lap_duration = lap.get("lap_duration")
                try:
                    driver_number = int(number)
                    lap_number = int(lap_no)
                    lap_time_s = float(lap_duration)
                except (TypeError, ValueError):
                    continue
                if lap_number <= 0 or not np.isfinite(lap_time_s) or lap_time_s <= 0:
                    continue
                max_lap_seen = max(max_lap_seen, lap_number)
                bucket = laps_by_driver_number.setdefault(driver_number, {})
                bucket[lap_number] = lap_time_s

            stints_by_driver_number: dict[int, list[dict]] = {}
            for stint in openf1_stints:
                number = stint.get("driver_number")
                try:
                    driver_number = int(number)
                except (TypeError, ValueError):
                    continue
                stints_by_driver_number.setdefault(driver_number, []).append(stint)

            openf1_pit_laps_by_driver_number: dict[int, list[int]] = {}
            if normalized_session == "race":
                try:
                    pits = openf1.load_pit_observations(session_key)
                except ProviderError:
                    pits = []
                for stop in pits:
                    if stop["lap"] is not None:
                        openf1_pit_laps_by_driver_number.setdefault(stop["provider_driver"], []).append(stop["lap"])

            raw_results = jolpica.load_official_results_rows(season, round_no, normalized_session)
            driver_id_to_name: dict[str, str] = {}
            official_laps_by_driver: dict[str, int] = {}
            for row in raw_results:
                driver = row.get("Driver", {})
                driver_id = driver.get("driverId")
                driver_name = map_driver(driver) if driver else None
                if driver_id and driver_name:
                    driver_id_to_name[driver_id] = driver_name
                if driver_name:
                    try:
                        official_laps_by_driver[driver_name] = int(row.get("laps", 0) or 0)
                    except (TypeError, ValueError):
                        pass
            pit_laps_by_driver = jolpica.load_pit_laps_by_driver(season, round_no, driver_id_to_name) if normalized_session == "race" else {}

            total_laps = expected_lap_count(season, round_no, raw_results) or max_lap_seen
            if total_laps <= 0:
                total_laps = 57

            drivers = []
            for result in rows:
                driver_name = result.get("driver")
                if not driver_name:
                    continue

                key_name = normalize_driver_label(driver_name)
                parts = str(driver_name).strip().split()
                drv_code = (parts[-1][:3] if parts else str(driver_name)[:3]).upper()
                driver_number = driver_number_by_name.get(key_name) or driver_number_by_code.get(drv_code)
                lap_times = laps_by_driver_number.get(driver_number, {}) if driver_number is not None else {}
                raw_stints_all = sorted(
                    stints_by_driver_number.get(driver_number, []),
                    key=lambda item: (
                        int(item.get("lap_start", 999) or 999),
                        int(item.get("stint_number", 999) or 999),
                    ),
                ) if driver_number is not None else []
                context = {"driver_number": driver_number, "session_key": session_key}
                evidence[driver_name] = context
                strategy = build_driver_strategy(
                    evidence=context,
                    result=result,
                    team=team_by_number.get(driver_number) if driver_number is not None else None,
                    total_laps=total_laps,
                    official_completed_laps=official_laps_by_driver.get(driver_name, 0),
                    lap_times=lap_times,
                    raw_stints_all=raw_stints_all,
                    boundary_source=pit_laps_by_driver.get(driver_name) or (
                        openf1_pit_laps_by_driver_number.get(driver_number, []) if driver_number is not None else []
                    ),
                )
                if strategy is not None:
                    drivers.append(strategy)

            if not any(driver["stints"] for driver in drivers):
                return _empty_tyre_strategy_payload()

            payload = {
                "season": season,
                "round": round_no,
                "race": round_payload.get("race"),
                "session": normalized_session,
                "total_laps": total_laps,
                "drivers": drivers,
                "source": "openf1",
                "notes": {
                    "compound": "OpenF1 supplies recorded compounds. UNKNOWN marks missing compounds or gaps in stint coverage.",
                    "metrics": "Observed pace trend uses timed laps against lap number. Traffic, pit stops and fuel load can affect it.",
                },
            }
            return payload
    except Exception:
        # Fallback below preserves availability when OpenF1 is unavailable.
        pass

    payload = _empty_tyre_strategy_payload()
    return payload
