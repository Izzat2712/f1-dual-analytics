from __future__ import annotations

import time
from threading import BoundedSemaphore

from fastapi import APIRouter, HTTPException, Query

from ..core import cache
from ..core.config import parse_warm_position_seasons, parse_warm_rounds, parse_warm_seasons
from ..services.seasons import get_season_data
from ..services.warmup import warm_positions_for_season

router = APIRouter()
_POSITION_WARMUP_SLOT = BoundedSemaphore(1)


@router.get("/api/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@router.get("/api/warmup")
def warmup(seasons: str | None = Query(None)) -> dict:
    season_values = parse_warm_seasons(seasons)
    warmed: list[dict[str, float | int]] = []
    for season in season_values:
        start = time.perf_counter()
        get_season_data(season)
        elapsed_ms = (time.perf_counter() - start) * 1000
        warmed.append({"season": season, "elapsed_ms": round(elapsed_ms, 2)})

    cached_seasons = sorted({
        season for (season, revision), (data, _) in cache.SEASON_CACHE.items()
        if data is not None and revision == cache.season_revision(season)
    })
    return {"status": "ok", "warmed": warmed, "cached_seasons": cached_seasons}


@router.get("/api/warmup/positions")
def warmup_positions(
    seasons: str | None = Query(None),
    rounds: str | None = Query(None),
) -> dict:
    season_values = parse_warm_position_seasons(seasons)
    target_rounds = parse_warm_rounds(rounds)
    if not _POSITION_WARMUP_SLOT.acquire(blocking=False):
        raise HTTPException(status_code=429, detail="Position warmup is busy.", headers={"Retry-After": "2"})
    try:
        deadline = time.monotonic() + 22
        warmed = []
        for season in season_values:
            if time.monotonic() >= deadline:
                break
            warmed.extend(warm_positions_for_season(season, target_rounds, deadline=deadline))
    finally:
        _POSITION_WARMUP_SLOT.release()

    positions = cache.POSITIONS_CACHE.items()
    revisions = {season: cache.season_revision(season) for season in {key[0] for key, _ in positions}}
    keys = {
        (season, round_no, session)
        for (season, round_no, session, revision, disk_revision, _), (payload, _) in positions
        if payload.get("laps") and revisions[season] == revision
        and disk_revision == cache.file_revision(cache.positions_cache_file(season, round_no, session))
    }
    return {
        "status": "ok",
        "warmed": warmed,
        "cached_position_keys": [f"{season}-{round_no}-{session}" for season, round_no, session in sorted(keys)],
    }
