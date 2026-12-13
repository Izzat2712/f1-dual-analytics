from __future__ import annotations

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from .core.config import allow_origins
from .providers.openf1 import fetch_openf1, get_openf1_sessions
from .routers import casual, engineering, health
from .services.positions import build_round_positions
from .services.warmup import preload_warm_seasons


# Keep the deferred updater imports available alongside the ASGI application.
__all__ = ["app", "build_round_positions", "fetch_openf1", "get_openf1_sessions"]

app = FastAPI(title="F1 Dual-Mode Analytics API", version="0.1.0")
app.add_middleware(
    CORSMiddleware,
    allow_origins=allow_origins or ["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)
app.add_event_handler("startup", preload_warm_seasons)

app.include_router(health.router)
app.include_router(casual.router)
app.include_router(engineering.router)
