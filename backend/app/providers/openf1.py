from __future__ import annotations

import time
from threading import Lock
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from ..analytics.drivers import normalize_driver_label
from ..analytics.pit_stops import normalize_openf1_pits
from ..analytics.timing import parse_iso8601
from ..core import cache, config
from ..core.rate_limit import RateLimit
from ..core.config import (
    OPENF1_ACCESS_TOKEN,
    OPENF1_BASE,
    OPENF1_PASSWORD,
    OPENF1_TOKEN_URL,
    OPENF1_USERNAME,
)
from .transport import ProviderError, cached_request, read_json, request_deadline, request_scope, revision_key


_RATE_LIMIT = RateLimit(0.34, 30, 60)
_TOKEN_LOCK = Lock()
_token = ""
_token_expiry = 0.0
_token_retry_at = 0.0


def get_openf1_access_token(deadline: float, *, rejected: str | None = None) -> str:
    global _token, _token_expiry, _token_retry_at
    if not OPENF1_USERNAME or not OPENF1_PASSWORD:
        return OPENF1_ACCESS_TOKEN
    if not _TOKEN_LOCK.acquire(timeout=max(0, deadline - time.monotonic())):
        raise ProviderError("authentication budget exhausted")
    try:
        now = time.monotonic()
        if _token and _token != rejected and _token_expiry > now:
            return _token
        if OPENF1_ACCESS_TOKEN and rejected is None:
            return OPENF1_ACCESS_TOKEN
        if _token_retry_at > now:
            raise ProviderError("authentication unavailable")
        payload = urlencode({"username": OPENF1_USERNAME, "password": OPENF1_PASSWORD}).encode("utf-8")
        request = Request(
            OPENF1_TOKEN_URL, data=payload,
            headers={"Content-Type": "application/x-www-form-urlencoded", "accept": "application/json"},
            method="POST",
        )
        try:
            result = read_json(urlopen, request, limiter=_RATE_LIMIT, deadline=deadline, timeout=4, attempts=1)
            token = result.get("access_token") if isinstance(result, dict) else None
            if not isinstance(token, str) or not token.strip():
                raise ProviderError("authentication unavailable")
        except ProviderError:
            _token_retry_at = time.monotonic() + cache.NEGATIVE_TTL
            raise
        try:
            expires_in = float(result.get("expires_in") or 3600)
        except (TypeError, ValueError):
            expires_in = 3600
        _token, _token_expiry = token.strip(), now + max(0, expires_in - 60)
        return _token
    finally:
        _TOKEN_LOCK.release()


def fetch_openf1(
    path: str,
    *,
    timeout_s: float | None = None,
    max_attempts: int | None = None,
    ingestion: bool = False,
    **query: str | int,
) -> list[dict]:
    qs = f"?{urlencode(sorted(query.items()))}" if query else ""
    url = f"{OPENF1_BASE}/{path}{qs}"
    timeout = timeout_s if timeout_s is not None else (18 if ingestion else 4)
    attempts = max_attempts if max_attempts is not None else (4 if ingestion else 1)
    if ingestion:
        deadline = time.monotonic() + 120
    else:
        timeout = min(timeout, 6)
        attempts = min(attempts, 2)
        deadline = request_deadline(8)

    if path == "location" and (
        not config.OPENF1_SPATIAL_ENABLED or ingestion
        or not all(query.get(k) for k in ("session_key", "driver_number", "date>", "date<"))
    ):
        raise ProviderError("selected location unavailable")
    selected = path in ("car_data", "location") and "date>" in query and "date<" in query

    def load():
        def get(token, tries):
            headers = {"accept": "application/json"}
            if token:
                headers["Authorization"] = f"Bearer {token}"
            return read_json(
                urlopen, Request(url, headers=headers), limiter=_RATE_LIMIT,
                deadline=deadline, timeout=timeout, attempts=tries,
                max_bytes=1024 * 1024 if selected else None,
            )

        token = get_openf1_access_token(deadline)
        try:
            data = get(token, attempts)
        except ProviderError as exc:
            if exc.status != 401 or not OPENF1_USERNAME or not OPENF1_PASSWORD:
                raise
            data = get(get_openf1_access_token(deadline, rejected=token), 1)
        if not isinstance(data, list) or any(not isinstance(row, dict) for row in data):
            raise ProviderError("invalid response")
        return data

    # Selected telemetry and Race Gaps retain normalized results in their services.
    if ingestion or selected or path == "intervals":
        return load()
    if path == "sessions":
        store = cache.OPENF1_SESSIONS_CACHE
    elif path == "car_data":
        store = cache.OPENF1_CAR_CACHE
    else:
        store = cache.OPENF1_CACHE
    return cached_request(store, (path, qs), load, provider="OpenF1", operation=path, deadline=deadline)


def cached_session_rows(path, session_key):
    query = urlencode({"session_key": session_key})
    rows = cache.OPENF1_CACHE.get((revision_key(), (path, query)))
    if not isinstance(rows, list):
        return []
    return [row for row in rows if str(row.get("session_key", session_key)) == str(session_key)]


def shorten_driver_lookup_ttl(session_key):
    query = "?" + urlencode({"session_key": session_key})
    cache.OPENF1_CACHE.shorten_ttl((revision_key(), ("drivers", query)), cache.NEGATIVE_TTL)


def shorten_lap_lookup_ttl(session_key, driver_number):
    query = "?" + urlencode({"driver_number": driver_number, "session_key": session_key})
    cache.OPENF1_CACHE.shorten_ttl((revision_key(), ("laps", query)), cache.NEGATIVE_TTL)


def load_pit_observations(session_key):
    store = cache.PIT_OBSERVATIONS_CACHE
    return store.load(
        (revision_key(), "openf1", session_key),
        lambda: normalize_openf1_pits(fetch_openf1("pit", session_key=session_key), session_key),
        ttl_for=lambda rows: cache.available_ttl(rows, store.ttl),
    )


def get_openf1_sessions(season: int, session_name: str, *, ingestion: bool = False) -> list[dict]:
    normalized_name = str(session_name or "Race").strip() or "Race"
    with request_scope(season) as revision:
        if ingestion:
            sessions = cache.OPENF1_SESSIONS_CACHE.load(
                ("ingestion", season, revision, normalized_name.lower()),
                lambda: fetch_openf1("sessions", year=season, session_name=normalized_name, ingestion=True),
                ttl_for=lambda rows: cache.available_ttl(rows, cache.OPENF1_SESSIONS_CACHE.ttl),
            )
        else:
            sessions = fetch_openf1("sessions", year=season, session_name=normalized_name)
    return sorted(sessions, key=lambda item: str(item.get("date_start", "")))


def pick_openf1_session(season: int, round_payload: dict, session_name: str, *, ingestion: bool = False) -> dict | None:
    race_date = parse_iso8601(round_payload.get("date"))
    if session_name not in {"Race", "Sprint"} or not race_date or race_date.year != season:
        return None

    def country_key(value: str | None) -> str:
        name = normalize_driver_label(value)
        return {"usa": "united states", "uk": "united kingdom", "uae": "united arab emirates"}.get(name, name)

    country = country_key((round_payload.get("track") or {}).get("country"))
    if not country:
        return None
    matches = []
    sessions = get_openf1_sessions(season, session_name, ingestion=True) if ingestion else get_openf1_sessions(season, session_name)
    for item in sessions:
        start = parse_iso8601(item.get("date_start"))
        if not start or start.year != season or str(item.get("year", season)) != str(season):
            continue
        if item.get("session_name") != session_name or not item.get("session_key"):
            continue
        if item.get("session_type", "Race") not in {"Race", session_name}:
            continue
        if country_key(item.get("country_name")) != country:
            continue
        days_before_race = (race_date.date() - start.date()).days
        if days_before_race in ((1, 2) if session_name == "Sprint" else (0,)):
            matches.append(item)
    return matches[0] if len(matches) == 1 else None


def load_openf1_session_driver_rows(
    season: int,
    round_payload: dict,
    session_kind: str = "race",
) -> list[dict]:
    normalized_session = str(session_kind or "race").strip().lower()
    if normalized_session not in {"race", "sprint"}:
        normalized_session = "race"

    openf1_session_name = "Sprint" if normalized_session == "sprint" else "Race"
    openf1_session = pick_openf1_session(season, round_payload, openf1_session_name)
    if not openf1_session or not openf1_session.get("session_key"):
        return []

    session_key = int(openf1_session["session_key"])
    openf1_drivers = fetch_openf1("drivers", session_key=session_key, timeout_s=6, max_attempts=2)
    rows = []
    for idx, item in enumerate(sorted(openf1_drivers, key=lambda row: (
        str(row.get("team_name", "")),
        str(row.get("full_name", "")),
        int(row.get("driver_number", 999) or 999),
    )), start=1):
        full_name = str(item.get("full_name", "")).strip()
        if not full_name:
            continue
        team_name = str(item.get("team_name", "")).strip()
        rows.append(
            {
                "position": idx,
                "driver": full_name.title() if full_name.isupper() else full_name,
                "team": team_name or None,
                "status": None,
                "grid": 0,
            }
        )
    return rows


def load_openf1_lap_times_by_driver(
    season: int,
    round_payload: dict,
    session_kind: str = "race",
    *,
    ingestion: bool = False,
) -> tuple[dict[str, dict[int, float]], int]:
    normalized_session = str(session_kind or "race").strip().lower()
    if normalized_session not in {"race", "sprint"}:
        normalized_session = "race"

    openf1_session_name = "Sprint" if normalized_session == "sprint" else "Race"
    openf1_session = pick_openf1_session(season, round_payload, openf1_session_name, ingestion=ingestion)
    if not openf1_session or not openf1_session.get("session_key"):
        return {}, 0

    session_key = int(openf1_session["session_key"])
    openf1_drivers = fetch_openf1("drivers", session_key=session_key, ingestion=ingestion)
    name_by_number: dict[int, str] = {}
    for item in openf1_drivers:
        try:
            driver_number = int(item.get("driver_number"))
        except (TypeError, ValueError):
            continue
        full_name = str(item.get("full_name", "")).strip()
        if full_name:
            name_by_number[driver_number] = full_name.title() if full_name.isupper() else full_name

    raw_laps = fetch_openf1("laps", session_key=session_key, ingestion=ingestion)
    lap_times_by_driver: dict[str, dict[int, float]] = {}
    max_lap_seen = 0
    for row in raw_laps:
        try:
            driver_number = int(row.get("driver_number"))
            lap_no = int(row.get("lap_number"))
            lap_time_s = float(row.get("lap_duration"))
        except (TypeError, ValueError):
            continue
        if lap_no <= 0 or lap_time_s <= 0:
            continue
        driver_name = name_by_number.get(driver_number)
        if not driver_name:
            continue
        max_lap_seen = max(max_lap_seen, lap_no)
        lap_times_by_driver.setdefault(driver_name, {})[lap_no] = lap_time_s

    return lap_times_by_driver, max_lap_seen
