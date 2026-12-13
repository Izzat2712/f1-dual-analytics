"""Single-session offline export. FastF1 is optional and imported only on demand."""

from datetime import date, timedelta
from itertools import groupby
import json
import math
from pathlib import Path

import pandas as pd

from ..core.config import is_cancelled_round
from ..core.identity import (
    CircuitIdentity, ConstructorEntry, DriverIdentity, MeetingIdentity,
    ProviderRef, ProviderSession, SessionEntry, SessionIdentity,
    match_provider_session, normalize_session_kind, resolve_session_entry,
)
from ..season_data import season_file

VERSION = "3.10.0"
DATASETS = {"session", "entries", "laps", "stints", "track_status",
            "session_status", "race_control_messages", "weather", "telemetry"}
REPO = Path(__file__).resolve().parents[3]


def isolated_path(path):
    target = Path(path).expanduser().resolve()
    if target.is_relative_to(REPO) or REPO.is_relative_to(target):
        raise ValueError("Choose a dedicated directory outside the repository")
    return target


def expected_session(season, round_no, label):
    kind = normalize_session_kind(season, label)
    path = season_file(season)
    if not kind or not path.is_file() or is_cancelled_round(season, round_no):
        raise ValueError("Unknown season, cancelled round or invalid session")
    snapshot = json.loads(path.read_text(encoding="utf-8"))
    rounds = [r for r in snapshot["rounds"] if r["round"] == round_no]
    if snapshot["season"] != season or len(rounds) != 1:
        raise ValueError("Expected one local round")
    race, = rounds
    track = race["track"]
    # Snapshots carry names, not Jolpica IDs. Never use the name as an external ID.
    circuit = CircuitIdentity({"Bahrain International Circuit": "bahrain",
                               "Autodromo Enzo e Dino Ferrari": "imola",
                               "Marina Bay Street Circuit": "marina_bay"}.get(track["name"], ""))
    meeting = MeetingIdentity(season, round_no, date.fromisoformat(race["date"]),
                              circuit, track["locality"])
    return SessionIdentity(meeting, kind)


def _text(value):
    text = "" if pd.isna(value) else str(value).strip()
    return None if text.casefold() in {"", "nan", "none", "<na>", "nat"} else text


def _number(value):
    if pd.isna(value) or not math.isfinite(float(value)):
        return None
    return float(value)


def _integer(value):
    number = _number(value)
    if number is None:
        return None
    if not number.is_integer():
        raise ValueError("Expected an integer")
    return int(number)


def _flag(value):
    return None if pd.isna(value) or value not in (True, False) else bool(value)


def _us(value):
    return None if pd.isna(value) else pd.Timedelta(value).value // 1000


def _utc(value):
    # Only use for FastF1 UTC fields, never local schedule or relative times.
    if pd.isna(value):
        return None
    return pd.to_datetime(value, utc=True).isoformat().replace("+00:00", "Z")


def _location(value):
    # FastF1 schedule locality vs snapshot locality.
    return {"Singapore": "Marina Bay"}.get(value, value)


def _select(expected, schedule, provider_round):
    meeting = expected.meeting
    candidates = []
    for i in range(len(schedule)):
        event = schedule.iloc[i]
        if event["RoundNumber"] != provider_round:
            continue
        slots = range(1, 6)
        kinds = {n: normalize_session_kind(meeting.season, _text(event[f"Session{n}"]) or "")
                 for n in slots}
        races = [n for n in slots if kinds[n] == "race"]
        if len(races) != 1:
            raise ValueError("Missing or ambiguous race date")
        race = event[f"Session{races[0]}Date"]
        for n in slots:
            if kinds[n] != expected.kind:
                continue
            start = event[f"Session{n}Date"]
            if pd.isna(start) or pd.isna(race) or start.tzinfo is None or race.tzinfo is None:
                raise ValueError("Missing event-local schedule timestamps")
            ref = ProviderRef("fastf1", f"{event.year}/{provider_round}/{n}")
            candidate = ProviderSession(ref, event.year, event[f"Session{n}"], provider_round,
                                        race.date(), start.date(), location=_location(event["Location"]))
            candidates.append((candidate, event, n, start))
    match = match_provider_session(expected, [c[0] for c in candidates], provider="fastf1",
                                   expected_provider_round=provider_round)
    if not match or len(candidates) != 1:
        raise ValueError("Missing, conflicting or ambiguous FastF1 session")
    candidate, event, slot, start = candidates[0]
    session = event.get_session(slot)
    if (_utc(session.date) != _utc(start)
            or normalize_session_kind(meeting.season, session.name) != expected.kind):
        raise ValueError("FastF1 session conflicts with schedule")
    return session, candidate


def _roster(expected, results):
    entries, rows = [], []
    sid = expected.session_id
    for row in results.to_dict("records"):
        number = _integer(row["DriverNumber"])
        name = _text(row.get("FullName"))
        code = _text(row.get("Abbreviation"))
        if not number or not name or not code:
            raise ValueError("Incomplete session roster")
        driver_id = _text(row.get("DriverId")) or f"fastf1:{sid}:{number}"
        team = _text(row.get("TeamName"))
        team_id = _text(row.get("TeamId")) or (f"fastf1:{team}" if team else None)
        entry = SessionEntry(sid, DriverIdentity(driver_id, name),
                             ConstructorEntry(sid, team_id) if team_id else None,
                             number, code, (ProviderRef("fastf1", str(number)),))
        if any(e.car_number == number or e.driver.driver_id == driver_id
               or e.abbreviation.casefold() == code.casefold() for e in entries):
            raise ValueError("Ambiguous session roster")
        entries.append(entry)
        rows.append(dict(entry_id=entry.entry_id, driver_id=driver_id, name=name,
                         car_number=number, abbreviation=code, constructor_id=team_id,
                         team=team, provider_ref=entry.provider_refs[0].key))
    if not entries:
        raise ValueError("Missing session roster")
    return entries, rows


def _laps(expected, entries, frame):
    rows = {}
    for lap in frame.to_dict("records"):
        entry = resolve_session_entry(expected, entries, car_number=_integer(lap.get("DriverNumber")),
                                      abbreviation=_text(lap.get("Driver")))
        number = _integer(lap.get("LapNumber"))
        if not entry or not number or number < 1 or (entry.car_number, number) in rows:
            raise ValueError("Invalid or ambiguous lap identity")
        generated = _flag(lap.get("FastF1Generated"))
        accurate = _flag(lap.get("IsAccurate"))
        sectors = [_us(lap.get(f"Sector{i}Time")) for i in range(1, 4)]
        duration = _us(lap.get("LapTime"))
        if generated is not False:
            sectors = [None] * 3
        if not accurate or not duration or duration < 0 or not all(s and s > 0 for s in sectors):
            duration = None
        start = _us(lap.get("LapStartTime"))
        start_date = lap.get("LapStartDate")
        end = _us(lap.get("Time")) if generated is False else None
        end_date = None
        if start is not None and end is not None:
            if end <= start:
                raise ValueError("Inverted lap timing boundaries")
            if not pd.isna(start_date):
                end_date = start_date + timedelta(microseconds=end-start)
        position = _integer(lap.get("Position")) if generated is False else None
        compound = (_text(lap.get("Compound")) or "UNKNOWN").upper()
        age = _number(lap.get("TyreLife"))
        stint = _integer(lap.get("Stint"))
        if generated is not False:
            age = None
        if compound == "UNKNOWN" and age is None:
            stint = None  # FastF1 can fill an absent tyre stream with stint 1
        rows[entry.car_number, number] = dict(
            driver_id=entry.driver.driver_id, lap=number, start_us=start, end_us=end,
            start_utc=_utc(start_date), end_utc=_utc(end_date),
            lap_us=duration, sectors_us=sectors, position=position,
            position_source="reconstructed" if position is not None else "missing",
            stint=stint, compound=compound, tyre_age_laps=age,
            fresh=_flag(lap.get("FreshTyre")) if stint is not None else None,
            pit_in_us=_us(lap.get("PitInTime")), pit_out_us=_us(lap.get("PitOutTime")),
            accurate=accurate, deleted=_flag(lap.get("Deleted")), generated=generated)
    return rows


def _stints(laps):
    result = []
    ordered = [laps[k] for k in sorted(laps) if laps[k]["generated"] is False]
    for (driver, stint), group in groupby(ordered, lambda lap: (lap["driver_id"], lap["stint"])):
        if stint is None:
            continue
        stint_laps = list(group)
        compounds = {lap["compound"] for lap in stint_laps} - {"UNKNOWN"}
        if len(compounds) > 1:
            raise ValueError("Conflicting compounds in one stint")
        first, last = stint_laps[0], stint_laps[-1]
        result.append(dict(driver_id=driver, stint=stint, first_lap=first["lap"],
                           last_lap=last["lap"], boundary_source="derived",
                           compound=next(iter(compounds), "UNKNOWN"), fresh=first["fresh"],
                           first_age_laps=first["tyre_age_laps"], last_age_laps=last["tyre_age_laps"]))
    return result


WEATHER = {"AirTemp": "air_c", "TrackTemp": "track_c", "Humidity": "humidity_pct",
           "Pressure": "pressure_mbar", "WindSpeed": "wind_m_s", "WindDirection": "wind_deg"}


def _conditions(dataset, frame):
    rows = []
    for row in frame.to_dict("records"):
        if dataset == "race_control_messages":
            item = {"utc": _utc(row["Time"]), "lap": _integer(row.get("Lap")),
                    "sector": _integer(row.get("Sector")), "car_number": _text(row.get("RacingNumber"))}
            for key in ("Category", "Message", "Status", "Flag", "Scope"):
                item[key.lower()] = _text(row.get(key))
        else:
            item = {"time_us": _us(row["Time"])}
            if dataset == "weather":
                # weather_data converts absent or malformed fields to 0/False.
                for field, key in WEATHER.items():
                    item[key] = _number(row.get(field)) or None
                item["rainfall"] = _flag(row.get("Rainfall")) or None
            else:
                item.update(status=_text(row.get("Status")), message=_text(row.get("Message")))
        rows.append(item)
    return rows


def _trace(frame, lap, season):
    start, end = lap["start_us"], lap["end_us"]
    if lap["generated"] is not False or start is None or end is None or end <= start:
        raise ValueError("Selected lap lacks usable timing boundaries")
    # Do not merge/resample. Only native car rows retain the parser's source marker.
    times = frame["SessionTime"]
    window = frame[(times >= pd.Timedelta(microseconds=start))
                   & (times < pd.Timedelta(microseconds=end))]
    samples = []
    for row in window.to_dict("records"):
        if _text(row.get("Source")) != "car" or pd.isna(row.get("Date")):
            continue
        drs = _integer(row.get("DRS")) if season < 2026 else None
        throttle = _number(row.get("Throttle"))
        if throttle is not None and not 0 <= throttle <= 100:
            throttle = None  # FastF1 documents 104 as an unavailable/error sentinel.
        channels = dict(speed_kmh=_number(row.get("Speed")), throttle_pct=throttle,
                        rpm=_integer(row.get("RPM")), gear=_integer(row.get("nGear")),
                        brake=_flag(row.get("Brake")), drs_raw=drs or None)
        provenance = {k: "recorded" if v is not None else "missing" for k, v in channels.items()}
        if season >= 2026:
            provenance["drs_raw"] = "unsupported"
        elif drs == 0:
            provenance["drs_raw"] = "uncertain"
        t = _us(row["SessionTime"])
        samples.append(dict(utc=_utc(row["Date"]), time_us=t, elapsed_us=t-start,
                            source="car", provenance=provenance, **channels))
    return dict(driver_id=lap["driver_id"], lap=lap["lap"], samples=samples)


def ingest_session(season, round_no, label, datasets, cache_dir, *, selections=(), provider_round=None):
    """Return one strict JSON-compatible batch. Selections are (car number, lap) pairs."""
    expected = expected_session(season, round_no, label)
    requested = set(datasets)
    if not requested or requested - DATASETS:
        raise ValueError("Invalid dataset selection")
    if ("telemetry" in requested) != bool(selections) or any(
            car <= 0 or lap <= 0 for car, lap in selections):
        raise ValueError("Telemetry requires explicit positive CAR:LAP selections only")
    cache = isolated_path(cache_dir)
    # Independent FastF1 schedule numbering, never apply Jolpica offsets implicitly.
    if provider_round is None:
        provider_round = round_no
    if provider_round < 1:
        raise ValueError("Invalid provider round")
    try:
        import fastf1
    except ImportError as exc:
        raise RuntimeError("Use an isolated environment with requirements-fastf1.txt") from exc
    if fastf1.__version__ != VERSION:
        raise RuntimeError(f"Provenance requires FastF1 {VERSION}")
    cache.mkdir(parents=True, exist_ok=True)
    fastf1.Cache.enable_cache(str(cache))
    schedule = fastf1.get_event_schedule(season, include_testing=False, backend="fastf1")
    session, candidate = _select(expected, schedule, provider_round)
    need_laps = bool(requested & {"laps", "stints", "telemetry"})
    session.load(laps=need_laps or bool(requested & {"session_status", "track_status"}),
                 telemetry="telemetry" in requested, weather="weather" in requested,
                 messages="race_control_messages" in requested or "laps" in requested)
    info = session.session_info
    meeting = info["Meeting"]
    actual = ProviderSession(candidate.ref, season, info["Name"], _integer(meeting["Number"]),
                             candidate.race_date, info["StartDate"].date(),
                             location=_location(meeting["Location"]))
    if (actual.provider_round is None or actual.session_date != candidate.session_date
            or not match_provider_session(expected, [actual], provider="fastf1",
                                          expected_provider_round=provider_round)):
        raise ValueError("Loaded session conflicts with expected meeting")
    entries, roster = _roster(expected, session.results)
    data = {"entries": roster}
    warnings = []
    failed = []
    laps = _laps(expected, entries, session.laps) if need_laps else {}
    if "laps" in requested:
        data["laps"] = list(laps.values())
    if "stints" in requested:
        data["stints"] = _stints(laps)
    for dataset in sorted(requested & {"track_status", "session_status", "race_control_messages", "weather"}):
        attr = "weather_data" if dataset == "weather" else dataset
        try:
            data[dataset] = _conditions(dataset, getattr(session, attr))
        except fastf1.exceptions.DataNotLoadedError:
            data[dataset] = []
            failed.append(dataset)
    if "weather" in requested:
        warnings.append("Weather zero/false may be parser defaults and are withheld.")
    if "telemetry" in requested:
        warnings.append("Experimental native car samples only. DRS zero is ambiguous and withheld.")
        data["telemetry"] = []
        try:
            cars = session.car_data
        except fastf1.exceptions.DataNotLoadedError:
            cars = {}
            failed.append("telemetry")
        for car, number in sorted(set(selections)):
            entry = resolve_session_entry(expected, entries, car_number=car)
            if entry is None:
                raise ValueError(f"Unknown session car {car}")
            lap = laps.get((car, number))
            if (not lap or str(car) not in cars or lap["generated"] is not False
                    or lap["start_us"] is None or lap["end_us"] is None):
                trace = dict(driver_id=entry.driver.driver_id, lap=number, samples=[])
            else:
                trace = _trace(cars[str(car)], lap, season)
            if not trace["samples"]:
                warnings.append(f"No native samples for {car}:{number}")
            data["telemetry"].append(trace)
    coverage = {key: len(rows) for key, rows in data.items()}
    warnings.extend(f"No observations for {key}" for key, count in coverage.items() if not count)
    if "telemetry" in requested:
        coverage["samples"] = sum(len(t["samples"]) for t in data["telemetry"])
    return {
        "schema_version": 1, "provider": "fastf1", "library_version": fastf1.__version__,
        "session": dict(session_id=expected.session_id, meeting_id=expected.meeting.meeting_id,
                        season=season, local_round=round_no, kind=expected.kind,
                        race_date=expected.meeting.race_date.isoformat(), location=expected.meeting.location,
                        circuit_id=expected.meeting.circuit.circuit_id or None,
                        provider_round=provider_round, provider_ref=candidate.ref.key,
                        meeting_key=_integer(meeting.get("Key")), session_key=_integer(info.get("Key")),
                        session_date=actual.session_date.isoformat(), scheduled_utc=_utc(session.date)),
        "datasets": data, "coverage": coverage, "warnings": warnings, "failed": failed,
        "provenance": {
            "timing": "FastF1 processed; lap times may be reconstructed from sectors",
            "lap_us": "withheld unless non-generated, accurate and complete",
            "lap_bounds": "FastF1 processed; UTC bounds derived from LapStartDate and relative times",
            "flags": "FastF1 assessments; deletion inferred from race control messages",
            "conditions": "provider status codes, messages and non-default weather observations",
            "position": "reconstructed by FastF1", "tyre_age_laps": "derived by FastF1",
            "stints": "observed lap bounds, not confirmed tyre changes",
            "timestamps": "UTC where provided; session-relative microseconds otherwise",
            "telemetry": "FastF1 millisecond UTC; relative times derived; brake is application",
        },
    }

