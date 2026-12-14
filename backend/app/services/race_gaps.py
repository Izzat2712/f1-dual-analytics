"""One race per request. Context is read only from warm session caches."""

import time

from ..analytics.race_control import positive_number
from ..analytics.race_gaps import FRESH_US, analyze, micros
from ..core import cache
from ..providers import openf1
from ..providers.transport import ProviderError, request_deadline, request_scope, revision_key
from .race_control import _fetch, _identities, _session_rows
from .seasons import get_round_payload

MAX_ROWS = 80_000


def _result(status, key=None, drivers=(), reason=None, missing=()):
    success = status in ("available", "empty")
    return {
        "source": "openf1" if success else "unavailable", "session_key": key,
        "availability": status, "drivers": list(drivers), "fresh_us": FRESH_US,
        "coverage": {
            "count": sum(d["count"] for d in drivers),
            "first_us": min((d["samples"][0][0] for d in drivers), default=None),
            "last_us": max((d["samples"][-1][0] for d in drivers), default=None),
        },
        "limitations": ["Positions describe recorded order. Event coverage may be incomplete."] if success else [],
        "diagnostics": {"reason": reason, "missing_resources": list(missing)},
    }


def _load(season, event):
    key = None
    try:
        selected = openf1.pick_openf1_session(season, event, "Race")
        key = positive_number(selected.get("session_key")) if selected else None
        if not key:
            return _result("unavailable", reason="no_matching_session")
        raw = _fetch("intervals", key)
    except ProviderError as exc:
        return _result("unavailable" if exc.status == 404 else "retrieval_failed", key, reason=exc.reason)
    if not raw:
        return _result("empty", key)
    rows = []
    key_text = str(key)
    for row in raw:
        if str(row.get("session_key", key)) != key_text:
            continue
        if len(rows) == MAX_ROWS:
            return _result("unavailable", key, reason="row_limit")
        rows.append(row)
    del raw
    if not rows:
        return _result("unavailable", key, reason="session_mismatch")

    missing = []

    def optional(path):
        try:
            return _session_rows(_fetch(path, key), key)
        except ProviderError:
            missing.append(path)
            return []

    positions = optional("position")
    numbers = {positive_number(r.get("driver_number")) for r in rows}
    identities = _identities(season, optional("drivers"), numbers)
    drivers = analyze(rows, positions, identities)
    if not drivers:
        return _result("unavailable", key, reason="invalid_observations")
    return _result("available", key, drivers, missing=missing)


def _context(cache_key, key):
    control = cache.RACE_CONTROL_CACHE.get(cache_key) or {}
    pits = cache.PIT_OBSERVATIONS_CACHE.get((revision_key(), "openf1", key)) or []
    bands = []
    for event in control.get("interruptions", []):
        start, end = micros(event["start_timestamp"]), micros(event["end_timestamp"])
        if start is not None and end is not None and start < end:
            bands.append([start, end, event["kind"]])
    return {"interruptions": bands, "pits": [[t, p["provider_driver"]] for p in pits
                                             if (t := micros(p["timestamp"])) is not None]}


def build_race_gaps(season, round_no, session):
    with request_scope(season) as revision:
        event = get_round_payload(season, round_no)
        cache_key = (season, round_no, session, revision, "openf1")
        store = cache.RACE_GAPS_CACHE
        if session != "race":
            data = _result("unsupported", reason="race_only")
        else:
            try:
                data = store.load(
                    cache_key, lambda: _load(season, event),
                    ttl_for=lambda d: cache.available_ttl(
                        d["source"] == "openf1" and not d["diagnostics"]["missing_resources"], store.ttl),
                    wait_timeout=max(0, request_deadline(22) - time.monotonic()),
                )
            except TimeoutError:
                data = _result("retrieval_failed", reason="request budget exhausted")
        context = _context(cache_key, data["session_key"]) if data["drivers"] else {"interruptions": [], "pits": []}
        return {"season": season, "round": round_no, "race": event["race"], "session": session,
                **data, **context}
