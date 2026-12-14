from __future__ import annotations

import asyncio
import random
from typing import Literal

from fastapi import APIRouter, Query, WebSocket
from pydantic import BaseModel, Field

from ..core.errors import validate_season
from ..services.h2h import build_h2h_payload
from ..services.pit_stops import build_pit_stops
from ..services.positions import build_round_positions
from ..services.race_control import build_race_control
from ..services.race_gaps import build_race_gaps
from ..services.race_pace import build_race_pace, build_session_insights
from ..services.seasons import get_driver_result, get_round_payload
from ..services.telemetry import build_round_telemetry_catalog, build_telemetry_comparison, build_telemetry_trace
from ..services.tyres import build_tyre_strategy
from ..simulation.qualifying import build_qualifying_simulator

router = APIRouter()


class TelemetryPayload(BaseModel):
    speed: list[float] = Field(default_factory=list)
    throttle: list[float] = Field(default_factory=list)
    brake: list[float] = Field(default_factory=list)
    window: int = 5


class LapPredictionInput(BaseModel):
    tyre_compound: Literal["SOFT", "MEDIUM", "HARD"]
    sector1: float
    sector2: float
    sector3: float
    tyre_age_laps: int
    track_temp_c: float


class StrategyInput(BaseModel):
    total_laps: int = 57
    pit_window_start: int = 15
    pit_window_end: int = 32
    simulations: int = 500


class NetworkInput(BaseModel):
    packets: int = 120
    base_latency_ms: float = 45.0
    jitter_ms: float = 12.0
    packet_loss_rate: float = 0.03
    bandwidth_mbps: float = 4.0


class EngineeringDriverInput(BaseModel):
    season: int = 2025
    round_no: int
    driver: str


@router.post("/api/engineering/driver-analysis")
def engineering_driver_analysis(payload: EngineeringDriverInput) -> dict:
    round_payload = get_round_payload(payload.season, payload.round_no)
    driver_result = get_driver_result(payload.season, payload.round_no, payload.driver)

    return {
        "season": payload.season,
        "round": payload.round_no,
        "race": round_payload["race"],
        "driver": payload.driver,
        "team": driver_result["team"],
        "race_result": {
            "position": driver_result["position"],
            "points": driver_result["points"],
            "status": driver_result["status"],
            "grid": driver_result["grid"],
        },
        "source": "unavailable",
        "telemetry": None,
        "lap_prediction": None,
        "strategy": None,
        "network": None,
        "explanations": {
            "telemetry": "No data",
            "lap_prediction": "No data",
            "strategy": "No data",
            "network": "No data",
        },
    }


@router.get("/api/engineering/positions/{round_no}")
def engineering_positions(
    round_no: int,
    season: int = Query(2025),
    session: Literal["race", "sprint"] = Query("race"),
) -> dict:
    validate_season(season)
    return build_round_positions(season, round_no, session, persist=False)


@router.get("/api/engineering/race-pace/{round_no}")
def engineering_race_pace(
    round_no: int,
    season: int = Query(2025),
    session: Literal["race", "sprint"] = Query("race"),
    policy: Literal["recorded", "timing_only", "representative"] = Query("timing_only"),
    conditions: Literal["dry", "wet"] | None = None,
    driver_a: str | None = None,
    driver_b: str | None = None,
) -> dict:
    validate_season(season)
    return build_race_pace(season, round_no, session, policy, conditions, driver_a, driver_b)


@router.get("/api/engineering/race-gaps/{round_no}")
def engineering_race_gaps(
    round_no: int,
    season: int = Query(2025),
    session: Literal["race", "sprint"] = Query("race"),
) -> dict:
    validate_season(season)
    return build_race_gaps(season, round_no, session)


@router.get("/api/engineering/race-control/{round_no}")
def engineering_race_control(
    round_no: int,
    season: int = Query(2025),
    session: Literal["race", "sprint"] = Query("race"),
) -> dict:
    validate_season(season)
    return build_race_control(season, round_no, session)


@router.get("/api/engineering/session-insights/{round_no}")
def engineering_session_insights(
    round_no: int,
    season: int = Query(2025),
    session: Literal["race", "sprint"] = Query("race"),
    policy: Literal["recorded", "timing_only", "representative"] = Query("timing_only"),
    conditions: Literal["dry", "wet"] | None = None,
) -> dict:
    validate_season(season)
    return build_session_insights(season, round_no, session, policy, conditions)


@router.get("/api/engineering/pit-stops/{round_no}")
def engineering_pit_stops(
    round_no: int,
    season: int = Query(2025),
    session: Literal["race", "sprint"] = Query("race"),
) -> dict:
    validate_season(season)
    return build_pit_stops(season, round_no, session)


@router.get("/api/engineering/tyre-strategy/{round_no}")
def engineering_tyre_strategy(
    round_no: int,
    season: int = Query(2025),
    session: Literal["race", "sprint"] = Query("race"),
    performance: bool = Query(False),
    policy: Literal["recorded", "timing_only", "clean_stint"] | None = Query(None),
    conditions: Literal["wet", "dry"] | None = Query(None),
) -> dict:
    validate_season(season)
    return build_tyre_strategy(season, round_no, session, performance=performance,
                               policy=policy, conditions=conditions)


@router.get("/api/engineering/h2h/{round_no}")
def engineering_h2h(
    round_no: int,
    season: int = Query(2025),
    driver_a: str | None = Query(None),
    driver_b: str | None = Query(None),
    session: Literal["race", "sprint"] = Query("race"),
) -> dict:
    validate_season(season)
    return build_h2h_payload(season, round_no, driver_a, driver_b, session)


@router.get("/api/engineering/telemetry/{round_no}")
def engineering_round_telemetry(
    round_no: int,
    season: int = Query(2025),
    session: Literal["race", "sprint"] = Query("race"),
) -> dict:
    validate_season(season)
    return build_round_telemetry_catalog(season, round_no, session)


@router.get("/api/engineering/telemetry/{round_no}/trace")
def engineering_round_telemetry_trace(
    round_no: int,
    season: int = Query(2025),
    driver: str = Query(""),
    lap: str = Query("fastest"),
    session: Literal["race", "sprint"] = Query("race"),
    representation: Literal["legacy", "analytical", "channels", "spatial"] = Query("legacy"),
) -> dict:
    return build_telemetry_trace(season, round_no, session, driver, lap, representation)


@router.get("/api/engineering/telemetry/{round_no}/compare")
def engineering_telemetry_comparison(
    round_no: int,
    driver_a: str = Query(..., min_length=1),
    driver_b: str = Query(..., min_length=1),
    season: int = Query(2025),
    session: Literal["race", "sprint"] = Query("race"),
    lap_a: str = Query("fastest"),
    lap_b: str = Query("fastest"),
) -> dict:
    validate_season(season)
    return build_telemetry_comparison(season, round_no, session, driver_a, driver_b, lap_a, lap_b)


@router.get("/api/engineering/quali-simulator/{round_no}")
def engineering_quali_simulator(
    round_no: int,
    season: int = Query(2025),
    simulations: int = Query(5000, ge=400, le=20000),
    chaos: float = Query(0.0, ge=0.0, le=1.0),
    form_bias: float = Query(0.0, ge=0.0, le=1.0),
) -> dict:
    validate_season(season)
    return build_qualifying_simulator(season, round_no, simulations, chaos, form_bias)


@router.post("/api/engineering/telemetry/analyze")
def telemetry_analyze(payload: TelemetryPayload) -> dict:
    return {
        "source": "unavailable",
        "smoothed": None,
        "summary": None,
    }


@router.post("/api/engineering/lap/predict")
def predict_lap_time(features: LapPredictionInput) -> dict:
    return {
        "source": "unavailable",
        "predicted_lap_time_s": None,
        "input": features.model_dump(),
        "model": None,
    }


@router.post("/api/engineering/strategy/simulate")
def strategy_simulation(payload: StrategyInput) -> dict:
    return {
        "source": "unavailable",
        "best_pit_lap": None,
        "best_avg_total_time_s": None,
        "candidates": [],
    }


@router.post("/api/engineering/network/simulate")
def network_simulation(payload: NetworkInput) -> dict:
    return {
        "source": "unavailable",
        "sent": payload.packets,
        "received": None,
        "loss_pct": None,
        "avg_latency_ms": None,
        "jitter_ms": None,
        "p95_latency_ms": None,
        "strategy_decision_risk": None,
    }


@router.websocket("/ws/network-stream")
async def network_stream(socket: WebSocket) -> None:
    await socket.accept()
    try:
        while True:
            packet = {
                "latency_ms": round(max(0.0, random.gauss(55, 12)), 2),
                "jitter_ms": round(max(0.0, random.gauss(9, 3)), 2),
                "loss": random.random() < 0.02,
                "queue_depth": random.randint(2, 12),
            }
            await socket.send_json(packet)
            await asyncio.sleep(0.75)
    except Exception:
        await socket.close()
