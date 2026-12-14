"""Retrieve race control notifications for one exact OpenF1 session on demand."""

import time
from collections import defaultdict

from ..analytics.drivers import canonical_driver_name
from ..analytics.race_control import interruption_intervals, normalize_events, positive_number, summarize
from ..core import cache
from ..providers import openf1
from ..providers.transport import ProviderError, request_deadline, request_scope
from ..season_data import normalize_constructor_name
from .seasons import get_round_payload


def _fetch(endpoint, session_key):
    return openf1.fetch_openf1(endpoint, session_key=session_key, timeout_s=6, max_attempts=2)


def _session_rows(rows, key):
    return [row for row in rows if str(row.get("session_key", key)) == str(key)]


def _identities(season, rows, numbers):
    choices = defaultdict(set)
    for row in rows:
        number = positive_number(row.get("driver_number"))
        name = canonical_driver_name(season, row.get("full_name"))
        if number in numbers and name:
            team = row.get("team_name")
            choices[number].add((name, normalize_constructor_name(season, team) if team else None))
    return {number: next(iter(values)) for number, values in choices.items() if len(values) == 1}


def _response(identity, availability, events=(), *, reason=None, driver_lookup_failed=False):
    available = availability in {"available", "empty"}
    limitations = []
    if available:
        limitations.append("Event coverage may be incomplete.")
        if any(event["lap"] is None for event in events):
            limitations.append("Some events have no recorded lap reference.")
    return {
        **identity, "source": "openf1" if available else "unavailable", "availability": availability,
        "events": list(events), "summary": summarize(events, available=available),
        "interruptions": interruption_intervals(events), "limitations": limitations,
        "diagnostics": {"reason": reason, "driver_lookup_failed": driver_lookup_failed},
    }


def _load(season, event, session, identity):
    try:
        selected = openf1.pick_openf1_session(season, event, session.title())
        key = positive_number(selected.get("session_key")) if selected else None
        if not key:
            return _response(identity, "unavailable", reason="no_matching_session")
        rows = _fetch("race_control", key)
    except ProviderError as exc:
        if exc.status == 404:
            return _response(identity, "unavailable", reason="provider_coverage_unavailable")
        return _response(identity, "retrieval_failed", reason=exc.reason)

    matched = _session_rows(rows, key)
    if rows and not matched:
        return _response(identity, "unavailable", reason="session_key_mismatch")
    if not matched:
        return _response(identity, "empty")

    numbers = {number for row in matched if (number := positive_number(row.get("driver_number")))}
    drivers, driver_lookup_failed = {}, False
    if numbers:
        try:
            drivers = _identities(season, _session_rows(_fetch("drivers", key), key), numbers)
        except ProviderError:
            driver_lookup_failed = True
    events = normalize_events(matched, drivers)
    return _response(identity, "available", events, driver_lookup_failed=driver_lookup_failed)


def build_race_control(season, round_no, session):
    with request_scope(season) as revision:
        event = get_round_payload(season, round_no)
        identity = {"season": season, "round": round_no, "race": event["race"], "session": session}
        store = cache.RACE_CONTROL_CACHE
        try:
            return store.load(
                (season, round_no, session, revision, "openf1"),
                lambda: _load(season, event, session, identity),
                ttl_for=lambda data: cache.available_ttl(data["source"] == "openf1", store.ttl),
                wait_timeout=max(0, request_deadline(22) - time.monotonic()),
            )
        except TimeoutError:
            return _response(identity, "retrieval_failed", reason="request budget exhausted")
