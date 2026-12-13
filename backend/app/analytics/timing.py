from __future__ import annotations

from datetime import datetime

import numpy as np

from ..analytics.drivers import normalize_driver_label
from ..core.config import LAPS_OVERRIDE_BY_SEASON_ROUND


def is_classified_finisher_status(status: str | None) -> bool:
    value = str(status or "").strip().lower()
    if value == "finished":
        return True
    if value == "lapped":
        return True
    if value.startswith("+"):
        return True
    if "lap" in value and any(ch.isdigit() for ch in value):
        return True
    return False


def is_non_starter_status(status: str | None) -> bool:
    value = str(status or "").strip().lower()
    return (
        "did not start" in value
        or value == "dns"
        or "withdrawn" in value
        or "did not qualify" in value
        or value == "dnq"
        or "excluded" in value
        or value == "dsq"
    )


def expected_lap_count(season: int, round_no: int, raw_results: list[dict] | None = None) -> int:
    override = LAPS_OVERRIDE_BY_SEASON_ROUND.get((season, round_no))
    if override is not None:
        return override
    rows = raw_results or []
    if rows:
        try:
            return max(0, int(rows[0].get("laps", 0) or 0))
        except (TypeError, ValueError):
            return 0
    return 0


def parse_lap_time_to_seconds(raw: str | None) -> float | None:
    value = str(raw or "").strip()
    if not value:
        return None
    parts = value.split(":")
    try:
        if len(parts) == 3:
            hours = int(parts[0])
            mins = int(parts[1])
            secs = float(parts[2])
            return (hours * 3600) + (mins * 60) + secs
        if len(parts) == 2:
            mins = int(parts[0])
            secs = float(parts[1])
            return (mins * 60) + secs
        return float(value)
    except (TypeError, ValueError):
        return None


def format_lap_time(seconds: float | None) -> str | None:
    if seconds is None or not np.isfinite(seconds) or seconds <= 0:
        return None
    mins = int(seconds // 60)
    secs = float(seconds - (mins * 60))
    return f"{mins}:{secs:06.3f}"


def parse_iso8601(text: str | None) -> datetime | None:
    raw = str(text or "").strip()
    if not raw:
        return None
    try:
        return datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        return None


def build_normalized_lap_times_lookup(lap_times_by_driver: dict[str, dict[int, float]]) -> dict[str, dict[int, float]]:
    normalized_lookup: dict[str, dict[int, float]] = {}
    for driver_name, laps in (lap_times_by_driver or {}).items():
        normalized_name = normalize_driver_label(driver_name)
        if not normalized_name:
            continue
        bucket = normalized_lookup.setdefault(normalized_name, {})
        for lap_no, lap_time_s in (laps or {}).items():
            try:
                lap_no_int = int(lap_no)
                lap_time_value = float(lap_time_s)
            except (TypeError, ValueError):
                continue
            if lap_no_int <= 0 or lap_time_value <= 0:
                continue
            existing = bucket.get(lap_no_int)
            if existing is None or lap_time_value < existing:
                bucket[lap_no_int] = lap_time_value
    return normalized_lookup


def count_lap_time_matches(rows: list[dict], lap_times_by_driver: dict[str, dict[int, float]]) -> int:
    if not rows or not lap_times_by_driver:
        return 0
    normalized_lookup = build_normalized_lap_times_lookup(lap_times_by_driver)
    matches = 0
    for row in rows:
        driver_name = row.get("driver")
        if not driver_name:
            continue
        lap_times = lap_times_by_driver.get(driver_name) or normalized_lookup.get(normalize_driver_label(driver_name))
        if lap_times:
            matches += 1
    return matches
