"""Local, single-writer storage for normalized FastF1 schema 1 batches."""

from collections import Counter
from datetime import date, datetime
import gzip
from hashlib import sha256
import json
import os
from pathlib import Path
import re
from tempfile import TemporaryDirectory

from ..core.identity import SessionIdentity, normalize_session_kind
from .fastf1_batch import DATASETS, VERSION, WEATHER, isolated_path

CHANNELS = ("speed_kmh", "throttle_pct", "rpm", "gear", "brake", "drs_raw")
HEAVY = {"laps", "weather", "race_control_messages", "telemetry"}


def _canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def _hash(value):
    return sha256(_canonical(value)).hexdigest()


def _require(ok, message):
    if not ok:
        raise ValueError(message)


def _positive(value):
    return type(value) is int and value > 0


def _utc(value):
    _require(isinstance(value, str) and value.endswith("Z") and "T" in value, "Expected UTC timestamp")
    return datetime.fromisoformat(value)


def _identity(expected: SessionIdentity, session):
    m = expected.meeting
    day = date.fromisoformat(session["session_date"])
    _require(session["session_id"] == expected.session_id and session["meeting_id"] == m.meeting_id
             and session["season"] == m.season and session["local_round"] == m.round_no
             and session["kind"] == expected.kind and session["location"] == m.location
             and session["circuit_id"] == (m.circuit.circuit_id or None)
             and session["race_date"] == m.race_date.isoformat()
             and (expected.session_date is None or day == expected.session_date)
             and _positive(session["provider_round"])
             and re.fullmatch(f"{m.season}/{session['provider_round']}/[1-5]", session["provider_ref"]),
             "Session mismatch")
    SessionIdentity(m, expected.kind, day)
    _require(abs((_utc(session["scheduled_utc"]).date() - day).days) <= 1, "Invalid schedule")


def _roster(expected, rows):
    drivers, numbers, codes = set(), set(), set()
    for row in rows:
        driver, number, code = row["driver_id"], row["car_number"], row["abbreviation"]
        _require(isinstance(driver, str) and driver and driver not in drivers
                 and row["entry_id"] == f"{expected.session_id}:driver:{driver}"
                 and _positive(number) and number not in numbers and row["provider_ref"] == str(number)
                 and row["name"] and code and code.upper() not in codes
                 and "constructor_id" in row and "team" in row, "Invalid roster entry")
        drivers.add(driver)
        numbers.add(number)
        codes.add(code.upper())
    _require(drivers, "Empty roster")
    return drivers


def _lap(row):
    sectors = row["sectors_us"]
    _require(_positive(row["lap"]) and isinstance(sectors, list) and len(sectors) == 3
             and all(s is None or _positive(s) for s in sectors), "Invalid lap or sector")
    for field in ("generated", "accurate", "deleted", "fresh"):
        _require(row[field] is None or type(row[field]) is bool, "Invalid lap flag")
    for field in ("start_us", "end_us", "pit_in_us", "pit_out_us"):
        _require(row[field] is None or type(row[field]) is int, "Invalid relative time")
    for field in ("start_utc", "end_utc"):
        if row[field] is not None:
            _utc(row[field])
    for unit in ("us", "utc"):
        start, end = row["start_" + unit], row["end_" + unit]
        if start is not None and end is not None:
            _require((end > start if unit == "us" else _utc(end) > _utc(start)), "Invalid lap bounds")
    if row["lap_us"] is not None:
        _require(_positive(row["lap_us"]) and row["generated"] is False and row["accurate"]
                 and all(sectors) and abs(sum(sectors) - row["lap_us"]) <= 3000, "Invalid timed lap")
    if row["generated"] is not False:
        _require(not any(sectors) and row["position"] is None, "Generated lap observations")
    position = row["position"]
    _require((position is None and row["position_source"] == "missing")
             or (_positive(position) and row["position_source"] == "reconstructed"), "Invalid position")
    _require(row["compound"] and (row["stint"] is None or _positive(row["stint"]))
             and (row["tyre_age_laps"] is None or row["tyre_age_laps"] >= 0), "Invalid tyre data")


def _trace(trace, season, laps):
    key = trace["driver_id"], trace["lap"]
    _require(_positive(key[1]), "Invalid trace lap")
    lap = laps.get(key)
    previous = -1
    for sample in trace["samples"]:
        _utc(sample["utc"])
        t, elapsed = sample["time_us"], sample["elapsed_us"]
        _require(sample["source"] == "car" and type(t) is int and type(elapsed) is int
                 and 0 <= elapsed and elapsed >= previous, "Invalid telemetry time or source")
        previous = elapsed
        if lap:
            _require(lap["generated"] is False and lap["start_us"] is not None
                     and t - lap["start_us"] == elapsed and lap["end_us"] is not None
                     and t < lap["end_us"], "Trace outside lap")
        for channel in CHANNELS:
            value, source = sample[channel], sample["provenance"][channel]
            if channel == "drs_raw" and season >= 2026:
                _require(value is None and source == "unsupported", "Unsupported DRS")
            elif value is None:
                _require(source == "missing" or (channel == "drs_raw" and source == "uncertain"),
                         "Invalid missing channel")
            else:
                valid = type(value) is bool if channel == "brake" else type(value) in (int, float)
                _require(valid and source == "recorded", "Invalid telemetry provenance")
                if channel == "drs_raw":
                    _require(_positive(value), "Ambiguous DRS")
                if channel == "throttle_pct":
                    _require(0 <= value <= 100, "Invalid throttle")


def _validate(expected, data):
    drivers = _roster(expected, data["entries"])
    laps = {}
    for row in data.get("laps", []):
        key = row["driver_id"], row["lap"]
        _require(key[0] in drivers and key not in laps, "Unknown driver or duplicate lap")
        _lap(row)
        laps[key] = row
    ends = {}
    for row in sorted(data.get("stints", []), key=lambda r: r["first_lap"]):
        driver, first, last = row["driver_id"], row["first_lap"], row["last_lap"]
        _require(driver in drivers and _positive(first) and _positive(last) and _positive(row["stint"])
                 and ends.get(driver, 0) < first <= last and row["boundary_source"] == "derived"
                 and row["compound"] and (row["fresh"] is None or type(row["fresh"]) is bool)
                 and all(row[k] is None or row[k] >= 0 for k in ("first_age_laps", "last_age_laps")),
                 "Invalid stint boundaries")
        ends[driver] = last
        for n in (first, last):
            lap = laps.get((driver, n))
            if lap:
                _require(lap["generated"] is False and lap["stint"] == row["stint"], "Inconsistent stint")
    seen = set()
    for trace in data.get("telemetry", []):
        key = trace["driver_id"], trace["lap"]
        _require(key[0] in drivers and key not in seen, "Unknown driver or duplicate trace")
        seen.add(key)
        _trace(trace, expected.meeting.season, laps)
    for name in ("weather", "session_status", "track_status", "race_control_messages"):
        for row in data.get(name, []):
            if name == "race_control_messages":
                if row["utc"] is not None:
                    _utc(row["utc"])
                _require(row["lap"] is None or _positive(row["lap"]), "Invalid message lap")
                _require({"message", "category", "status", "flag", "sector", "scope", "car_number"}
                         <= row.keys(), "Incomplete race control message")
            else:
                _require(row["time_us"] is None or type(row["time_us"]) is int, "Invalid status time")
                if name == "weather":
                    _require(all(row[k] is None or type(row[k]) in (int, float) for k in WEATHER.values())
                             and (row["rainfall"] is None or type(row["rainfall"]) is bool), "Invalid weather")
                else:
                    _require("status" in row and "message" in row, "Incomplete status")


def _usable(name, row):
    if name == "laps":
        return row["generated"] is False and (row["lap_us"] is not None or any(row["sectors_us"]))
    if name == "telemetry":
        return any(row[k] is not None for k in CHANNELS)
    if name == "race_control_messages":
        return row["utc"] and (row["message"] or row["flag"] or row["status"])
    if name == "weather":
        return row["time_us"] is not None and any(row[k] is not None for k in (*WEATHER.values(), "rainfall"))
    if name in ("track_status", "session_status"):
        return row["time_us"] is not None and row["status"]
    return True


def _summary(name, rows):
    missing = Counter(k for row in rows for k, v in row.items() if v is None or v == "UNKNOWN")
    usable = sum(bool(_usable(name, row)) for row in rows)
    stats = dict(count=len(rows), usable=usable, missing=dict(missing))
    partial = usable < len(rows)
    if name in ("entries", "laps", "stints"):
        stats["drivers"] = len({r["driver_id"] for r in rows})
    if name == "laps":
        stats["timed"] = sum(r["lap_us"] is not None for r in rows)
        stats["sectors"] = sum(s is not None for r in rows for s in r["sectors_us"])
        stats["generated"] = sum(r["generated"] is True for r in rows)
        stats["compounds"] = sum(r["generated"] is False and r["compound"] != "UNKNOWN" for r in rows)
        partial |= stats["timed"] < len(rows)
    if name == "telemetry":
        partial |= bool(missing)
    if name == "weather":
        partial |= bool(missing)
    if name == "stints":
        partial |= bool(missing["compound"])
    if name == "entries":
        partial |= bool(missing["constructor_id"])
    stats["availability"] = "unavailable" if not usable else "partial" if partial else "available"
    return stats


def _relative(name, trace=None):
    if trace is not None:
        # Session-scoped fallback IDs can contain characters invalid in Windows paths.
        driver = _hash(trace["driver_id"])
        return f"telemetry/{driver}/{trace['lap']}.json.gz"
    return name + (".json.gz" if name in HEAVY else ".json")


def _build(expected, session, data, provenance, warnings, failures):
    _identity(expected, session)
    _validate(expected, data)
    artifacts, datasets = {}, {}
    for name, rows in data.items():
        if name == "telemetry":
            traces = []
            for trace in sorted(rows, key=lambda t: (t["driver_id"], t["lap"])):
                path = _relative(name, trace)
                stats = _summary(name, trace["samples"])
                stats.update(driver_id=trace["driver_id"], lap=trace["lap"])
                if stats["usable"]:
                    stats.update(path=path, sha256=_hash(trace))
                    artifacts[path] = trace
                traces.append(stats)
            count = sum(t["count"] for t in traces)
            state = "unavailable" if not any(t["usable"] for t in traces) else (
                "available" if all(t["availability"] == "available" for t in traces) else "partial")
            datasets[name] = dict(availability=state, traces=traces, count=count,
                                  drivers=len({t["driver_id"] for t in traces if t["usable"]}))
        else:
            stats = _summary(name, rows)
            if stats["usable"]:
                path = _relative(name)
                stats.update(path=path, sha256=_hash(rows))
                artifacts[path] = rows
            datasets[name] = stats
        if name in failures and datasets[name]["availability"] == "unavailable":
            datasets[name]["availability"] = "failed"
    manifest = dict(manifest_version=1, schema_version=1, session=session, provider="fastf1",
                    library_version=VERSION, datasets=datasets, provenance=provenance,
                    warnings=sorted(set(warnings)))
    manifest["revision"] = _hash(manifest)
    return manifest, artifacts


def _prepare(expected, batch):
    data = batch["datasets"]
    _require(batch["schema_version"] == 1 and batch["provider"] == "fastf1"
             and batch["library_version"] == VERSION and data.keys() <= DATASETS - {"session"}
             and all(isinstance(rows, list) for rows in data.values()), "Invalid schema or datasets")
    warnings, provenance = batch["warnings"], batch["provenance"]
    failures = set(batch.get("failed", []))
    _require(failures <= data.keys() - {"entries"}, "Invalid failed dataset")
    _require(isinstance(warnings, list) and all(isinstance(w, str) for w in warnings)
             and {"timing", "position", "stints", "telemetry", "lap_us"} <= provenance.keys()
             and all(isinstance(v, str) and v for v in provenance.values()), "Invalid quality metadata")
    _canonical(data)
    manifest, _ = _build(expected, batch["session"], data, provenance, warnings, failures)
    _require(all(manifest["datasets"][k]["availability"] == "failed" for k in failures),
             "Failed dataset contains usable observations")
    return manifest


def validate_batch(expected, batch):
    """Describe the incoming batch alone, without writing or consulting an active revision."""
    try:
        return _prepare(expected, batch)
    except (KeyError, TypeError, AttributeError) as exc:
        raise ValueError(f"Malformed batch: {exc}") from exc


def _inside(base, relative):
    path = (base / relative).resolve()
    _require(path.is_relative_to(base), "Path escapes storage root")
    return path


def _folder(root, expected):
    m = expected.meeting
    _require(normalize_session_kind(m.season, expected.kind) == expected.kind, "Invalid session kind")
    return _inside(isolated_path(root), f"{m.season}/{m.round_no:02d}/{expected.kind}")


def _revision(folder, revision):
    _require(re.fullmatch("[0-9a-f]{64}", revision), "Invalid revision")
    return _inside(folder, "revisions/" + revision)


def _check_manifest(expected, manifest, revision):
    _require(manifest["revision"] == revision == _hash({k: v for k, v in manifest.items() if k != "revision"})
             and manifest["manifest_version"] == manifest["schema_version"] == 1
             and manifest["provider"] == "fastf1" and manifest["library_version"] == VERSION,
             "Invalid manifest or revision hash")
    _identity(expected, manifest["session"])
    for name, stats in manifest["datasets"].items():
        _require(name in DATASETS - {"session"}, "Invalid dataset")
        for item in stats["traces"] if name == "telemetry" else [stats]:
            if item["availability"] in ("available", "partial"):
                _require(item["path"] == _relative(name, item if name == "telemetry" else None),
                         "Invalid artifact path")


def read_manifest(root, expected, revision=None):
    folder = _folder(root, expected)
    base = _revision(folder, revision) if revision is not None else folder
    manifest = json.loads(_inside(base, "manifest.json").read_bytes())
    _check_manifest(expected, manifest, revision or manifest["revision"])
    return manifest


def _read(base, item):
    raw = _inside(base, item["path"]).read_bytes()
    if item["path"].endswith(".gz"):
        raw = gzip.decompress(raw)
    value = json.loads(raw)
    _require(_hash(value) == item["sha256"], "Artifact hash mismatch")
    return value


def read_dataset(root, expected, name, *, driver_id=None, lap=None, revision=None):
    """Return one hash-checked dataset or selected trace. Absent data returns None."""
    _require(name in DATASETS, "Unknown dataset")
    manifest = read_manifest(root, expected, revision)
    if name == "session":
        return manifest["session"]
    item = manifest["datasets"].get(name)
    if name == "telemetry":
        _require(driver_id and _positive(lap), "Select a driver and lap")
        item = next((t for t in (item or {}).get("traces", [])
                     if t["driver_id"] == driver_id and t["lap"] == lap), None)
    if not item or "path" not in item:
        return None
    return _read(_revision(_folder(root, expected), manifest["revision"]), item)


def _merge(base, previous, incoming, data):
    """Keep old artifacts for omitted or unusable datasets, down to individual traces."""
    _require(previous["session"] == incoming["session"]
             and previous["provenance"] == incoming["provenance"], "Conflicting revision identity")
    for name, item in previous["datasets"].items():
        if name == "telemetry":
            traces = {(t["driver_id"], t["lap"]): t for t in data.get(name, [])}
            for old in item["traces"]:
                key = old["driver_id"], old["lap"]
                if key in traces and any(_usable(name, s) for s in traces[key]["samples"]):
                    continue
                if "path" in old:
                    traces[key] = _read(base, old)
                elif key not in traces:
                    traces[key] = dict(driver_id=key[0], lap=key[1], samples=[])
            data[name] = list(traces.values())
        elif "path" in item and "path" not in incoming["datasets"].get(name, {}):
            data[name] = _read(base, item)
        elif name not in data:
            data[name] = []


def _verify(base, expected, manifest, artifacts):
    stored = json.loads(_inside(base, "manifest.json").read_bytes())
    _check_manifest(expected, stored, manifest["revision"])
    _require(stored == manifest, "Stored manifest mismatch")
    for path, value in artifacts.items():
        _read(base, dict(path=path, sha256=_hash(value)))


def activate(root, expected, batch):
    """Validate, stage and locally activate a complete snapshot. Return (manifest, changed)."""
    folder = _folder(root, expected)
    incoming = validate_batch(expected, batch)
    active = _inside(folder, "manifest.json")
    data = dict(batch["datasets"])
    # Per-attempt gaps belong in the CLI report. Active availability describes the merged data.
    warnings = [w for w in batch["warnings"] if not w.startswith(("No observations for ", "No native samples for "))]
    failures = set(batch.get("failed", []))
    previous = None
    if active.exists():
        previous = read_manifest(root, expected)
        _merge(_revision(folder, previous["revision"]), previous, incoming, data)
        for name, item in previous["datasets"].items():
            if name not in incoming["datasets"] and item["availability"] == "failed":
                failures.add(name)
        # Preserve provider caveats for carried observations, not transient fetch errors.
        warnings.extend(w for w in previous["warnings"] if w.startswith(("Weather ", "Experimental ")))
    manifest, artifacts = _build(expected, incoming["session"], data, batch["provenance"],
                                 warnings, failures)
    target = _revision(folder, manifest["revision"])
    target.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=folder, prefix=".candidate-") as tmp:
        stage = Path(tmp)
        if not target.exists():
            candidate = stage / "revision"
            candidate.mkdir()
            for relative, value in artifacts.items():
                path = candidate / relative
                path.parent.mkdir(parents=True, exist_ok=True)
                raw = _canonical(value)
                path.write_bytes(gzip.compress(raw, mtime=0) if relative.endswith(".gz") else raw)
            (candidate / "manifest.json").write_bytes(_canonical(manifest))
            _verify(candidate, expected, manifest, artifacts)
            candidate.rename(target)
        else:
            _verify(target, expected, manifest, artifacts)
        if previous == manifest:
            return manifest, False
        pending = stage / "manifest.json"
        pending.write_bytes(_canonical(manifest))
        os.replace(pending, active)
    return manifest, True

