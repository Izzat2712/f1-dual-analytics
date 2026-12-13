from __future__ import annotations

from fastapi import HTTPException

from ..season_data import SUPPORTED_SEASONS


def validate_season(season: int) -> None:
    if season not in SUPPORTED_SEASONS:
        raise HTTPException(
            status_code=400,
            detail=f"Season {season} is not supported. Supported: {SUPPORTED_SEASONS[0]}-{SUPPORTED_SEASONS[-1]}",
        )
