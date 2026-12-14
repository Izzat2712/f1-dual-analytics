from __future__ import annotations

import json
import os
import time
from collections import OrderedDict
from concurrent.futures import Future
from pathlib import Path
from tempfile import NamedTemporaryFile
from threading import Lock

from ..season_data import POSITIONS_CACHE_VERSION, season_file


NEGATIVE_TTL = 15


class TTLCache:
    """Process-local LRU with monotonic expiry and one loader per key."""

    def __init__(self, maxsize, ttl, *, clock=None):
        self.maxsize = maxsize
        self.ttl = ttl
        self.clock = clock or time.monotonic
        self._entries = OrderedDict()
        self._inflight = {}
        self._lock = Lock()

    def _prune(self, now):
        for key in [key for key, (_, expiry) in self._entries.items() if expiry <= now]:
            del self._entries[key]

    def items(self):
        with self._lock:
            self._prune(self.clock())
            return tuple((key, value) for key, (value, _) in self._entries.items())

    def get(self, key):
        with self._lock:
            entry = self._entries.get(key)
            if entry is None:
                return None
            if entry[1] <= self.clock():
                del self._entries[key]
                return None
            self._entries.move_to_end(key)
            return entry[0]

    def load(self, key, loader, *, ttl_for=None, wait_timeout=None):
        with self._lock:
            now = self.clock()
            entry = self._entries.get(key)
            if entry is not None and entry[1] > now:
                self._entries.move_to_end(key)
                return entry[0]
            future = self._inflight.get(key)
            leader = future is None
            if leader:
                future = self._inflight[key] = Future()
        if not leader:
            return future.result(timeout=wait_timeout)
        try:
            value = loader()
            ttl = ttl_for(value) if ttl_for else self.ttl
            with self._lock:
                now = self.clock()
                self._prune(now)
                if ttl > 0:
                    self._entries[key] = (value, now + ttl)
                    self._entries.move_to_end(key)
                    while len(self._entries) > self.maxsize:
                        self._entries.popitem(last=False)
            future.set_result(value)
            return value
        except BaseException as exc:
            future.set_exception(exc)
            raise
        finally:
            with self._lock:
                del self._inflight[key]

    def shorten_ttl(self, key, ttl):
        with self._lock:
            if key in self._entries:
                value, expiry = self._entries[key]
                self._entries[key] = (value, min(expiry, self.clock() + ttl))


def available_ttl(value, ttl):
    return ttl if value else NEGATIVE_TTL


SEASON_CACHE = TTLCache(8, 900)
TEAMMATES_CACHE = TTLCache(8, 900)
RELIABILITY_CACHE = TTLCache(8, 900)
POSITIONS_CACHE = TTLCache(96, 900)
TYRE_STRATEGY_CACHE = TTLCache(64, 300)
TYRE_PERFORMANCE_CACHE = TTLCache(24, 300)
PIT_OBSERVATIONS_CACHE = TTLCache(64, 300)
PIT_STOPS_CACHE = TTLCache(24, 300)
RACE_LAPS_CACHE = TTLCache(12, 300)
RACE_PACE_CACHE = TTLCache(24, 300)
SESSION_INSIGHTS_CACHE = TTLCache(24, 300)
RACE_CONTROL_CACHE = TTLCache(24, 300)
RACE_GAPS_CACHE = TTLCache(4, 300)
H2H_CACHE = TTLCache(48, 300)
H2H_DRIVER_CACHE = TTLCache(64, 300)
TELEMETRY_CATALOG_CACHE = TTLCache(64, 300)
TELEMETRY_WINDOW_CACHE = TTLCache(64, 300)
TELEMETRY_TRACE_CACHE = TTLCache(32, 300)
TELEMETRY_SPATIAL_CACHE = TTLCache(16, 300)
OPENF1_CACHE = TTLCache(128, 300)
OPENF1_CAR_CACHE = TTLCache(12, 120)
OPENF1_SESSIONS_CACHE = TTLCache(24, 300)
JOLPICA_CACHE = TTLCache(384, 300)
ROUND_SESSION_SCHEDULE_CACHE = TTLCache(96, 300)
SEASON_SESSION_SCHEDULE_CACHE = TTLCache(12, 300)
QUALI_SIM_CACHE = TTLCache(16, 900)
POSITIONS_CACHE_DIR = Path(__file__).resolve().parents[2] / "data" / "positions_cache"


def file_revision(path):
    try:
        stat = path.stat()
    except OSError:
        return None
    return stat.st_mtime_ns, stat.st_ctime_ns, stat.st_size, stat.st_ino


def season_revision(season):
    return file_revision(season_file(season))


def positions_cache_file(season: int, round_no: int, session_kind: str = "race") -> Path:
    normalized_session = str(session_kind or "race").strip().lower()
    if normalized_session not in {"race", "sprint"}:
        normalized_session = "race"
    return POSITIONS_CACHE_DIR / f"{season}_{round_no}_{normalized_session}.json"


def has_position_observations(payload: dict) -> bool:
    if payload.get("source") in {"unavailable", "synthetic"}:
        return False
    drivers = {row.get("driver") for row in (payload.get("drivers") or []) if isinstance(row, dict)}
    return any(
        type(row.get("lap")) is int and row["lap"] > 0
        and any(name and name != "lap" and name in drivers and type(position) is int and position > 0
                for name, position in row.items())
        for row in (payload.get("laps") or []) if isinstance(row, dict)
    )


def load_positions_from_disk(season: int, round_no: int, session_kind: str = "race") -> dict | None:
    normalized_session = str(session_kind or "race").strip().lower()
    if normalized_session not in {"race", "sprint"}:
        normalized_session = "race"
    target = positions_cache_file(season, round_no, normalized_session)
    try:
        payload = json.loads(target.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(payload, dict):
        return None
    if payload.get("season") != season or payload.get("round") != round_no:
        return None
    payload_session = str(payload.get("session", "race")).strip().lower()
    if payload_session not in {"race", "sprint"}:
        payload_session = "race"
    if payload_session != normalized_session:
        return None
    if payload.get("cache_version") not in (POSITIONS_CACHE_VERSION, str(POSITIONS_CACHE_VERSION)):
        return None
    if not has_position_observations(payload):
        return None
    return payload


def save_positions_to_disk(payload: dict, round_revision: str) -> None:
    season = payload.get("season")
    round_no = payload.get("round")
    if not isinstance(season, int) or not isinstance(round_no, int) or not has_position_observations(payload):
        return
    POSITIONS_CACHE_DIR.mkdir(parents=True, exist_ok=True)
    session_kind = str(payload.get("session", "race")).strip().lower()
    if session_kind not in {"race", "sprint"}:
        session_kind = "race"
    target = positions_cache_file(season, round_no, session_kind)
    stored = {**payload, "cache_version": POSITIONS_CACHE_VERSION, "round_revision": round_revision}
    temporary = NamedTemporaryFile(dir=target.parent, encoding="utf-8", mode="w", delete=False)
    staging_path = Path(temporary.name)
    try:
        with temporary:
            json.dump(stored, temporary, separators=(",", ":"))
        os.replace(staging_path, target)
    finally:
        staging_path.unlink(missing_ok=True)
