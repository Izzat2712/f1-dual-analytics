from __future__ import annotations

import os

from ..season_data import SUPPORTED_SEASONS


OPENF1_BASE = "https://api.openf1.org/v1"
OPENF1_SPATIAL_ENABLED = os.getenv("OPENF1_SPATIAL_ENABLED", "").strip() == "1"
OPENF1_TOKEN_URL = "https://api.openf1.org/token"
OPENF1_ACCESS_TOKEN = os.getenv("OPENF1_ACCESS_TOKEN", "").strip()
OPENF1_USERNAME = os.getenv("OPENF1_USERNAME", "").strip()
OPENF1_PASSWORD = os.getenv("OPENF1_PASSWORD", "").strip()

raw_origins = os.getenv("CORS_ALLOW_ORIGINS", "*")
allow_origins = [item.strip() for item in raw_origins.split(",") if item.strip()]

LAPS_OVERRIDE_BY_SEASON_ROUND = {
    (2022, 8): 51,   # Azerbaijan
    (2022, 9): 70,   # Canada
    (2022, 10): 52,  # British
    (2022, 16): 53,  # Italian
    (2023, 3): 58,   # Australia
    (2023, 9): 71,   # Austrian
    (2023, 10): 52,  # British
    (2023, 11): 70,  # Hungarian
    (2023, 12): 44,  # Belgian
    (2023, 13): 72,  # Dutch
    (2023, 14): 51,  # Italian
    (2023, 15): 62,  # Singapore
    (2023, 16): 53,  # Japanese
    (2023, 17): 57,  # Qatar
    (2023, 18): 56,  # United States
    (2023, 19): 71,  # Mexico City
    (2023, 20): 71,  # Sao Paulo
    (2023, 21): 50,  # Las Vegas
    (2023, 22): 58,  # Abu Dhabi
}

LIVE_ROUND_OFFSET_BY_SEASON = {}
LIVE_RESULT_ROUND_OVERRIDES = {}
CANCELLED_ROUNDS_BY_SEASON = {}

DRIVER_NAME_ALIASES_BY_SEASON = {
    2026: {
        "andrea kimi antonelli": "Kimi Antonelli",
        "nico hulkenberg": "Nico Hulkenberg",
        "sergio perez": "Sergio Perez",
    },
}


def external_round_no(season: int, round_no: int) -> int | None:
    if round_no in CANCELLED_ROUNDS_BY_SEASON.get(season, set()):
        return None
    override = LIVE_RESULT_ROUND_OVERRIDES.get((season, round_no))
    if override:
        return override
    offset = LIVE_ROUND_OFFSET_BY_SEASON.get(season, 0)
    if offset and round_no > max(CANCELLED_ROUNDS_BY_SEASON.get(season, {0})):
        return max(1, round_no - offset)
    return round_no


def local_round_no_from_external(season: int, live_round_no: int) -> int:
    offset = LIVE_ROUND_OFFSET_BY_SEASON.get(season, 0)
    if offset and live_round_no >= 4:
        return live_round_no + offset
    return live_round_no


def is_cancelled_round(season: int, round_no: int) -> bool:
    return round_no in CANCELLED_ROUNDS_BY_SEASON.get(season, set())


def parse_warm_seasons(raw: str | None = None) -> list[int]:
    if raw is None:
        raw = os.getenv("WARM_SEASONS", str(max(SUPPORTED_SEASONS)))
    values: list[int] = []
    for token in raw.split(","):
        token = token.strip()
        if not token:
            continue
        try:
            season = int(token)
        except ValueError:
            continue
        if season in SUPPORTED_SEASONS:
            values.append(season)
    return list(dict.fromkeys(values))


def parse_warm_rounds(raw: str | None = None) -> list[int] | None:
    if raw is None:
        raw = os.getenv("WARM_POSITION_ROUNDS", "").strip()
    if not raw or raw.lower() == "all":
        return None
    values: list[int] = []
    for token in raw.split(","):
        token = token.strip()
        if not token:
            continue
        try:
            round_no = int(token)
        except ValueError:
            continue
        if round_no > 0:
            values.append(round_no)
    return list(dict.fromkeys(values))


def parse_warm_position_seasons(raw: str | None = None) -> list[int]:
    if raw is None:
        raw = os.getenv("WARM_POSITION_SEASONS", os.getenv("WARM_SEASONS", str(max(SUPPORTED_SEASONS))))
    return parse_warm_seasons(raw)


def historical_dataset_root() -> str | None:
    if os.getenv("HISTORICAL_DATASETS_ENABLED", "0").strip().lower() in {"1", "true", "yes"}:
        return os.getenv("HISTORICAL_DATASET_ROOT", "").strip() or None
    return None
