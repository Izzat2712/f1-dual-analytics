from __future__ import annotations

import logging

from fastapi import HTTPException

from ..analytics.reliability import build_season_reliability
from ..analytics.teammates import build_teammate_comparisons
from ..core import cache
from ..core.errors import validate_season
from ..season_data import read_season_snapshot


def get_season_teammates(season: int) -> dict:
    return _load_comparison(season, cache.TEAMMATES_CACHE, build_teammate_comparisons)


def get_season_reliability(season: int) -> dict:
    return _load_comparison(season, cache.RELIABILITY_CACHE, build_season_reliability, include_revision=True)


def _load_comparison(season, result_cache, build, *, include_revision=False):
    validate_season(season)
    revision = cache.season_revision(season)

    def load():
        try:
            snapshot = read_season_snapshot(season)
        except (OSError, ValueError, RuntimeError, KeyError, TypeError) as exc:
            logging.getLogger(__name__).error("Season %s snapshot load failed (%s)", season, type(exc).__name__)
            raise HTTPException(status_code=500, detail=f"Failed to load season {season}.") from exc
        result = build(snapshot)
        if include_revision:
            result["snapshot_revision"] = "-".join(map(str, revision)) if revision is not None else None
        return result

    return result_cache.load((season, revision), load)
