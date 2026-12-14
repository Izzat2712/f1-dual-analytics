from __future__ import annotations

from datetime import timedelta, timezone
from threading import BoundedSemaphore
import time

from fastapi import HTTPException

from .race_pace import provider_lap
from ..analytics.eligibility import evaluate_laps
from ..analytics.drivers import (
    resolve_driver_selection,
    normalize_driver_label,
)
from ..analytics.telemetry import (
    analytical_trace,
    MAX_GAP_S,
    CHANNELS,
    downsample_rows,
    to_float_or_none,
    metric_stats,
    normalize_car_samples,
)
from ..analytics.telemetry_comparison import compare_traces
from ..analytics.telemetry_windows import window_analysis
from ..analytics.telemetry_spatial import normalize_locations, spatial_analysis
from ..analytics.timing import (
    build_normalized_lap_times_lookup,
    count_lap_time_matches,
    expected_lap_count,
    format_lap_time,
    parse_iso8601,
)
from ..core import cache, config
from ..core.identity import (
    CircuitIdentity, DriverIdentity, MeetingIdentity, SessionEntry, SessionIdentity, resolve_session_entry,
)
from ..providers import jolpica, openf1
from ..providers.transport import ProviderError, request_scope, request_deadline
from ..season_data import map_driver, normalize_constructor_name
from ..services.seasons import get_round_payload


def build_round_telemetry_catalog(season: int, round_no: int, session_kind: str = "race") -> dict:
    normalized_session = str(session_kind or "race").strip().lower()
    if normalized_session not in {"race", "sprint"}:
        normalized_session = "race"

    with request_scope(season) as revision:
        remaining = request_deadline(22) - time.monotonic()
        try:
            if remaining <= 0:
                raise TimeoutError
            return cache.TELEMETRY_CATALOG_CACHE.load(
                (season, round_no, normalized_session, revision),
                lambda: _fetch_telemetry_catalog(season, round_no, normalized_session),
                ttl_for=lambda payload: cache.available_ttl(
                    payload["drivers"] and all(driver["laps"] for driver in payload["drivers"]),
                    cache.TELEMETRY_CATALOG_CACHE.ttl,
                ),
                wait_timeout=remaining,
            )
        except TimeoutError:
            raise HTTPException(status_code=504, detail="Telemetry catalog request budget exhausted.") from None


def _fetch_telemetry_catalog(season, round_no, normalized_session):
    round_payload = get_round_payload(season, round_no)
    rows_source = round_payload.get("sprint") if normalized_session == "sprint" else round_payload.get("results")
    rows = sorted(rows_source or [], key=lambda row: int(row.get("position", 999) or 999))

    if not rows:
        raw_rows = jolpica.load_official_results_rows(season, round_no, normalized_session)
        for item in raw_rows:
            driver_info = item.get("Driver", {})
            driver_name = map_driver(driver_info) if driver_info else None
            if not driver_name:
                continue
            rows.append(
                {
                    "position": int(item.get("position", 999) or 999),
                    "driver": driver_name,
                    "team": normalize_constructor_name(season, item.get("Constructor", {}).get("name")),
                }
            )
        rows.sort(key=lambda row: int(row.get("position", 999) or 999))
    if not rows:
        try:
            rows = openf1.load_openf1_session_driver_rows(season, round_payload, normalized_session)
        except ProviderError:
            rows = []

    raw_results = jolpica.load_official_results_rows(season, round_no, normalized_session)
    lap_times_by_driver: dict[str, dict[int, float]] = {}
    max_lap_seen = 0
    source = "unavailable"
    row_driver_count = sum(1 for row in rows if row.get("driver"))
    if normalized_session == "race":
        driver_id_to_name: dict[str, str] = {}
        for row in raw_results:
            driver = row.get("Driver", {})
            driver_id = driver.get("driverId")
            driver_name = map_driver(driver) if driver else None
            if driver_id and driver_name:
                driver_id_to_name[driver_id] = driver_name
        if driver_id_to_name:
            try:
                lap_times_by_driver, max_lap_seen = jolpica.load_lap_times_by_driver(season, round_no, driver_id_to_name)
                if lap_times_by_driver:
                    source = "jolpica"
            except Exception:
                lap_times_by_driver, max_lap_seen = {}, 0

    current_match_count = count_lap_time_matches(rows, lap_times_by_driver) if lap_times_by_driver else 0
    should_try_openf1 = not lap_times_by_driver
    if normalized_session == "race" and row_driver_count and current_match_count < row_driver_count:
        should_try_openf1 = True

    if should_try_openf1:
        try:
            openf1_lap_times_by_driver, openf1_max_lap_seen = openf1.load_openf1_lap_times_by_driver(
                season,
                round_payload,
                normalized_session,
            )
            openf1_match_count = count_lap_time_matches(rows, openf1_lap_times_by_driver) if openf1_lap_times_by_driver else 0
            if openf1_lap_times_by_driver and (not lap_times_by_driver or openf1_match_count > current_match_count):
                lap_times_by_driver = openf1_lap_times_by_driver
                max_lap_seen = openf1_max_lap_seen
                source = "openf1"
        except Exception:
            if not lap_times_by_driver:
                lap_times_by_driver, max_lap_seen = {}, 0

    expected_total_laps = expected_lap_count(season, round_no, raw_results)
    fallback_laps = 24 if normalized_session == "sprint" else 57
    total_laps = max(1, expected_total_laps or max_lap_seen or fallback_laps)
    if not lap_times_by_driver:
        if rows:
            payload = {
                "season": season,
                "round": round_no,
                "race": round_payload.get("race"),
                "session": normalized_session,
                "source": "unavailable",
                "total_laps": total_laps,
                "drivers": [
                    {
                        "driver": row.get("driver"),
                        "team": row.get("team"),
                        "position": int(row.get("position", idx + 1) or (idx + 1)),
                        "laps": [],
                        "fastest_lap": None,
                    }
                    for idx, row in enumerate(rows)
                    if row.get("driver")
                ],
            }
            return payload
        payload = {
            "season": season,
            "round": round_no,
            "race": round_payload.get("race"),
            "session": normalized_session,
            "source": "unavailable",
            "total_laps": 0,
            "drivers": [],
        }
        return payload

    normalized_lap_times_by_driver = build_normalized_lap_times_lookup(lap_times_by_driver)
    drivers: list[dict] = []
    for row in rows:
        driver_name = row.get("driver")
        if not driver_name:
            continue
        lap_times = lap_times_by_driver.get(driver_name) or normalized_lap_times_by_driver.get(
            normalize_driver_label(driver_name),
            {},
        )
        available_laps = sorted(int(lap_no) for lap_no in lap_times.keys() if int(lap_no) > 0)

        fastest_lap = None
        if lap_times:
            fastest_lap_no, fastest_time_s = min(lap_times.items(), key=lambda item: float(item[1]))
            fastest_lap = {
                "lap": int(fastest_lap_no),
                "lap_time_s": round(float(fastest_time_s), 3),
                "lap_time": format_lap_time(float(fastest_time_s)),
            }
        drivers.append(
            {
                "driver": driver_name,
                "team": row.get("team"),
                "position": int(row.get("position", len(drivers) + 1) or (len(drivers) + 1)),
                "laps": available_laps,
                "fastest_lap": fastest_lap,
            }
        )

    payload = {
        "season": season,
        "round": round_no,
        "race": round_payload.get("race"),
        "session": normalized_session,
        "source": source,
        "total_laps": total_laps,
        "drivers": drivers,
    }
    return payload


_TRACE_SLOTS = BoundedSemaphore(2)
MAX_OBSERVATIONS = 2000


def _utc(value):
    ts = parse_iso8601(value)
    return ts.astimezone(timezone.utc) if ts and ts.tzinfo else None


def _matches(row, session_key, number):
    return (str(row.get("session_key", session_key)) == str(session_key)
            and str(row.get("driver_number")) == str(number))


def _resolve_window(season, round_no, round_payload, session_kind, driver_name, requested_lap):
    session_name = "Sprint" if session_kind == "sprint" else "Race"
    session = openf1.pick_openf1_session(season, round_payload, session_name)
    if not session:
        return None
    session_key = int(session["session_key"])
    drivers = [row for row in openf1.fetch_openf1("drivers", session_key=session_key)
               if str(row.get("session_key", session_key)) == str(session_key)]
    meeting = MeetingIdentity(season, round_no, parse_iso8601(round_payload["date"]).date(),
                              CircuitIdentity(""), (round_payload.get("track") or {}).get("locality"))
    identity = SessionIdentity(meeting, session_kind, parse_iso8601(session["date_start"]).date())
    entries = [
        SessionEntry(identity.session_id, DriverIdentity(str(row["driver_number"]), row["full_name"]),
                     car_number=int(row["driver_number"]))
        for row in drivers if row.get("full_name") and str(row.get("driver_number")).isdigit()
    ]
    entry = resolve_session_entry(identity, entries, display_name=driver_name)
    if not entry or not entry.car_number:
        openf1.shorten_driver_lookup_ttl(session_key)
        return None
    driver_number = entry.car_number
    matches = [row for row in drivers if _matches(row, session_key, driver_number)]
    if len(matches) != 1:
        openf1.shorten_driver_lookup_ttl(session_key)
        return None
    raw_laps = openf1.fetch_openf1(
        "laps",
        session_key=session_key,
        driver_number=driver_number,
        timeout_s=6,
        max_attempts=2,
    )
    window = _lap_window(raw_laps, session_key, driver_number, requested_lap, session_kind)
    if not window or not window.get("start"):
        openf1.shorten_lap_lookup_ttl(session_key, driver_number)
        if not window:
            return None
    return {**window, "team": matches[0].get("team_name"), "meeting_key": session.get("meeting_key")}


def _lap_window(raw_laps, session_key, driver_number, requested_lap, session_kind):
    lap_rows: list[dict] = []
    for row in raw_laps:
        if not _matches(row, session_key, driver_number):
            continue
        raw_number = row.get("lap_number")
        if isinstance(raw_number, bool) or not str(raw_number).isdigit():
            continue
        lap_no = int(raw_number)
        if lap_no <= 0:
            continue
        lap_rows.append(
            {
                "lap_number": lap_no,
                "observation": provider_lap(row, lap_no, session_kind),
                "lap_duration": None if isinstance(row.get("lap_duration"), bool) else to_float_or_none(row.get("lap_duration")),
                "date_start": _utc(row.get("date_start")),
                "sectors": tuple(row.get(f"duration_sector_{i}") for i in (1, 2, 3)),
            }
        )
    if not lap_rows:
        return None
    lap_rows.sort(key=lambda item: item["lap_number"])
    available_laps = sorted({int(item["lap_number"]) for item in lap_rows})
    if not available_laps:
        return None

    timed_laps = [item for item in lap_rows if isinstance(item.get("lap_duration"), (int, float)) and item["lap_duration"] > 0]
    fastest_lap = None
    if timed_laps:
        fastest = min(timed_laps, key=lambda item: float(item["lap_duration"]))
        fastest_lap = {
            "lap": int(fastest["lap_number"]),
            "lap_time_s": round(float(fastest["lap_duration"]), 3),
            "lap_time": format_lap_time(float(fastest["lap_duration"])),
        }

    requested_lap_norm = str(requested_lap or "").strip().lower()
    if requested_lap_norm in {"fastest", "fast"}:
        if not fastest_lap:
            return None
        selected_lap = int(fastest_lap["lap"])
    else:
        try:
            selected_lap = int(requested_lap)
        except (TypeError, ValueError):
            return None
        if selected_lap not in available_laps:
            return None

    selected = [row for row in lap_rows if row["lap_number"] == selected_lap]
    following = [row for row in lap_rows if row["lap_number"] == selected_lap + 1]
    if len(selected) != 1:
        return None
    row = selected[0]
    start = row["date_start"]
    next_start = following[0]["date_start"] if following else None
    duration = row["lap_duration"]
    observation = row["observation"]
    if any(item["observation"].get("pit_out") is True for item in following):
        observation["pit_in"] = True
    evidence = {
        "session_key": session_key, "driver_number": driver_number, "selected_lap": selected_lap,
        "recorded_lap_s": duration if duration and duration > 0 else None,
        "sectors": row["sectors"],
        "pit": observation.get("pit_out") is True or observation.get("pit_in") is True,
    }
    evidence["eligibility"] = {
        "timing_only": bool(evaluate_laps([observation], "timing_only")["included"]),
        "representative": bool(evaluate_laps([observation], "representative")["included"]),
        "conditions": observation.get("conditions"),
    }
    if len(following) > 1 or start is None or (next_start and next_start <= start):
        return evidence
    timed_end = start + timedelta(seconds=duration) if duration and duration > 0 else None
    end = min((ts for ts in (timed_end, next_start) if ts), default=None)
    if not end or end <= start:
        return evidence
    return {
        **evidence,
        "available_laps": available_laps, "fastest_lap": fastest_lap,
        "start": start, "end": end,
        "window_source": "lap_duration" if end == timed_end else "next_lap_start",
        "timing_conflict": bool(timed_end and next_start and abs((timed_end-next_start).total_seconds()) > MAX_GAP_S),
    }


def _load_native(season, window):
    session_key, number = window["session_key"], window["driver_number"]
    start, end = window["start"], window["end"]
    pad = timedelta(seconds=MAX_GAP_S)
    raw = openf1.fetch_openf1(
        "car_data", session_key=session_key, driver_number=number, timeout_s=6, max_attempts=2,
        **{"date>": (start-pad).isoformat(), "date<": (end+pad).isoformat()},
    )
    if len(raw) > MAX_OBSERVATIONS:
        return None
    scoped = []
    for row in raw:
        if (_matches(row, session_key, number)
                and str(row.get("lap_number", window["selected_lap"])) == str(window["selected_lap"])):
            ts = _utc(row.get("date"))
            if ts and start-pad <= ts <= end+pad:
                scoped.append((ts, row))
    if not any(start <= ts < end for ts, _ in scoped):
        return None
    scoped.sort(key=lambda item: item[0])
    rows = normalize_car_samples([row for _, row in scoped], season)
    return [(ts, row) for (ts, _), row in zip(scoped, rows)]


def _load_locations(window):
    start, end = window["start"], window["end"]
    session, number = window["session_key"], window["driver_number"]
    meeting = window["meeting_key"]
    raw = openf1.fetch_openf1(
        "location", session_key=session, driver_number=number, timeout_s=6, max_attempts=2,
        **{"date>": start.isoformat(), "date<": end.isoformat()},
    )
    if len(raw) > MAX_OBSERVATIONS:
        return None
    scoped = []
    for row in raw:
        if row.get("session_key") is None or not _matches(row, session, number):
            continue
        if meeting is not None and str(row.get("meeting_key", meeting)) != str(meeting):
            continue
        if str(row.get("lap_number", window["selected_lap"])) != str(window["selected_lap"]):
            continue
        ts = _utc(row.get("date"))
        if ts and start <= ts < end:
            scoped.append(((ts - start).total_seconds(), row))
    return normalize_locations(scoped)


def _cached(store, key, loader):
    # Wrap misses so TTLCache can distinguish a negative entry from no entry.
    def load():
        try:
            return (loader(),)
        except (ProviderError, ValueError, TypeError, KeyError, OverflowError):
            return (None,)

    def freshness(result):
        value = result[0]
        if store is cache.TELEMETRY_WINDOW_CACHE and value:
            value = value.get("start")
        return cache.available_ttl(value, store.ttl)

    return store.load(key, load, ttl_for=freshness,
                      wait_timeout=max(0, request_deadline(22) - time.monotonic()))[0]


def _selected_trace(season, round_no, session, revision, driver, requested, representation):
    base = (season, round_no, session, revision)
    window = _cached(
        cache.TELEMETRY_WINDOW_CACHE, (*base, driver, requested),
        lambda: _resolve_window(season, round_no, get_round_payload(season, round_no), session, driver, requested),
    )
    if not window:
        return None
    if not window.get("start"):
        return window if representation == "channels" else None
    selection = (window["session_key"], window["driver_number"], window["selected_lap"],
                 window["start"], window["end"])
    native = _cached(cache.TELEMETRY_TRACE_CACHE, (*base, "normalized_car_v1", *selection),
                     lambda: _load_native(season, window))
    if representation == "spatial":
        locations = _cached(cache.TELEMETRY_SPATIAL_CACHE, (*base, "location_v1", *selection, window["meeting_key"]),
                            lambda: _load_locations(window))
        car = analytical_trace(native, window, include_context=True) if native else {}
        return {**window, **car, "locations": locations}
    if not native:
        return window
    if representation != "legacy":
        return {**window, **analytical_trace(native, window, include_context=representation == "channels")}
    rows = [row for ts, row in native if window["start"] <= ts < window["end"]]
    # Legacy progress and statistics count duplicate native rows, excluding boundary context.
    samples = []
    for row in downsample_rows(rows):
        index = row["sample"] - rows[0]["sample"]
        progress = round(100 * index / max(1, len(rows) - 1), 2)
        samples.append(dict(row, sample=index + 1, sample_progress_pct=progress, distance_pct=progress))
    return {**window, "samples": samples, "original_samples": len(rows),
            "stats": {key: metric_stats(rows, key) for key in CHANNELS}}


def build_telemetry_trace(season: int, round_no: int, session: str, driver: str, lap: str,
                          representation: str = "legacy") -> dict:
    if representation == "spatial" and not config.OPENF1_SPATIAL_ENABLED:
        return {"season": season, "round": round_no, "session": session, "race": None,
                "representation": representation, **spatial_analysis({"driver": driver, "requested": lap}, disabled=True)}
    with request_scope(season) as revision:
        return _build_telemetry_trace(season, round_no, session, driver, lap, revision, representation)


def build_telemetry_comparison(season, round_no, session, driver_a, driver_b, lap_a, lap_b):
    with request_scope(season) as revision:
        catalog = build_round_telemetry_catalog(season, round_no, session)

        def select(driver, lap):
            name, entry, trace = _selection(season, round_no, session, driver, lap, revision, catalog, "analytical")
            return {**(trace or {}), "driver": name, "requested": lap,
                    "team": (trace or {}).get("team") or entry.get("team")}

        return {"season": season, "round": round_no, "race": catalog.get("race"), "session": session,
                **compare_traces(select(driver_a, lap_a), select(driver_b, lap_b), season)}


def _selection(season, round_no, session, driver, lap, revision, catalog, representation):
    available_drivers = [item.get("driver") for item in catalog.get("drivers", []) if item.get("driver")]
    resolved_driver = resolve_driver_selection(driver, available_drivers)
    if not resolved_driver or sum(normalize_driver_label(name) == normalize_driver_label(resolved_driver)
                                  for name in available_drivers) != 1:
        raise HTTPException(status_code=404, detail="Driver not found for telemetry selection.")

    driver_entry = next(
        (item for item in catalog.get("drivers", []) if item.get("driver") == resolved_driver),
        None,
    )
    if not driver_entry:
        raise HTTPException(status_code=404, detail="Telemetry driver payload unavailable.")

    requested_lap = str(lap or "").strip().lower()
    if requested_lap in {"fastest", "fast"}:
        requested_lap = "fastest"
    else:
        try:
            requested_lap = str(int(lap))
        except (TypeError, ValueError):
            raise HTTPException(status_code=400, detail="Lap must be a number or 'fastest'.")

    openf1_trace = None
    if _TRACE_SLOTS.acquire(timeout=max(0, request_deadline(22) - time.monotonic())):
        try:
            openf1_trace = _selected_trace(season, round_no, session, revision, resolved_driver,
                                           requested_lap, representation)
        except TimeoutError:
            pass
        finally:
            _TRACE_SLOTS.release()
    return resolved_driver, driver_entry, openf1_trace


def _build_telemetry_trace(season, round_no, session, driver, lap, revision, representation):
    catalog = build_round_telemetry_catalog(season, round_no, session)
    analytical = representation == "analytical"
    resolved_driver, driver_entry, openf1_trace = _selection(
        season, round_no, session, driver, lap, revision, catalog, representation)
    if representation in ("channels", "spatial"):
        trace = openf1_trace or {}
        analyze = spatial_analysis if representation == "spatial" else window_analysis
        return {"season": season, "round": round_no, "session": session, "race": catalog.get("race"),
                "representation": representation, **analyze({
                    **trace, "driver": resolved_driver, "requested": lap,
                    "team": trace.get("team") or driver_entry.get("team"),
                })}
    available_laps = [int(x) for x in driver_entry.get("laps", []) if isinstance(x, int) and int(x) > 0]
    notes: list[str] = []

    if openf1_trace and openf1_trace.get("samples"):
        samples = openf1_trace["samples"]
        selected_lap = int(openf1_trace.get("selected_lap") or 0)
        response_available_laps = [
            int(x) for x in (openf1_trace.get("available_laps") or []) if isinstance(x, int) and int(x) > 0
        ]
        fastest_lap_payload = openf1_trace.get("fastest_lap")
        source = "openf1"
    else:
        return {
            "season": season,
            "round": round_no,
            "race": catalog.get("race"),
            "session": catalog.get("session"),
            "source": "unavailable",
            "notes": [],
            "axis": "sample_progress_pct",
            "driver": {
                "name": resolved_driver,
                "team": driver_entry.get("team"),
                "position": driver_entry.get("position"),
            },
            "lap": {
                "requested": lap,
                "selected": None,
                "fastest_lap": driver_entry.get("fastest_lap"),
                "available_laps": available_laps,
            },
            "stats": {
                "speed": {"min": None, "max": None, "avg": None},
                "gear": {"min": None, "max": None, "avg": None},
                "throttle": {"min": None, "max": None, "avg": None},
                "brake": {"min": None, "max": None, "avg": None},
                "rpm": {"min": None, "max": None, "avg": None},
                "drs": {"min": None, "max": None, "avg": None},
            },
            "samples": [],
            **({"representation": "analytical", "coordinates": {}, "coverage": None} if analytical else {}),
        }

    response = {
        "season": season,
        "round": round_no,
        "race": catalog.get("race"),
        "session": catalog.get("session"),
        "source": source,
        "notes": notes,
        "driver": {
            "name": resolved_driver,
            "team": openf1_trace.get("team") if openf1_trace and openf1_trace.get("team") else driver_entry.get("team"),
            "position": driver_entry.get("position"),
        },
        "lap": {
            "requested": lap,
            "selected": selected_lap,
            "fastest_lap": fastest_lap_payload,
            "available_laps": response_available_laps,
        },
        "stats": openf1_trace["stats"],
        "samples": samples,
    }
    if analytical:
        response.update(representation="analytical")
        for key in ("session_key", "driver_number", "coordinates", "coverage", "boundaries", "provenance"):
            response[key] = openf1_trace[key]
    else:
        response.update(axis="sample_progress_pct", quality={
            "window_source": openf1_trace["window_source"],
            "original_samples": openf1_trace["original_samples"],
            "downsampled": len(samples) < openf1_trace["original_samples"],
            "channel_fill": "none",
        })
    return response
