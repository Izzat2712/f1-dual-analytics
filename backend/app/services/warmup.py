from __future__ import annotations

import os
import time

from ..core.config import parse_warm_position_seasons, parse_warm_rounds, parse_warm_seasons
from ..providers.transport import request_scope
from ..services.positions import warm_round_positions
from ..services.seasons import get_season_data


def warm_positions_for_season(
    season: int, rounds: list[int] | None = None, *, deadline: float | None = None,
) -> list[dict]:
    remaining = 22 if deadline is None else deadline - time.monotonic()
    with request_scope(season, seconds=remaining):
        season_data = get_season_data(season)
        all_rounds = {int(r["round"]) for r in season_data.get("rounds", [])}
    target_rounds = rounds if rounds is not None else sorted(all_rounds)
    warmed: list[dict] = []
    for round_no in target_rounds:
        if round_no not in all_rounds:
            continue
        remaining = 22 if deadline is None else deadline - time.monotonic()
        if remaining <= 0:
            break
        start = time.perf_counter()
        with request_scope(season, seconds=remaining):
            source = warm_round_positions(season, round_no)
        warmed.append({
            "season": season,
            "round": round_no,
            "source": source,
            "elapsed_ms": round((time.perf_counter() - start) * 1000, 2),
        })
    return warmed


def preload_warm_seasons() -> None:
    for season in parse_warm_seasons():
        try:
            get_season_data(season)
        except Exception:
            # Keep startup resilient even if one warm season fails.
            pass
    if os.getenv("WARM_POSITIONS_ON_STARTUP", "0").strip().lower() in {"1", "true", "yes"}:
        rounds = parse_warm_rounds()
        for season in parse_warm_position_seasons():
            try:
                warm_positions_for_season(season, rounds)
            except Exception:
                # Keep startup resilient even if one warm season fails.
                pass
