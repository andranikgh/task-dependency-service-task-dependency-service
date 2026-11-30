from __future__ import annotations

import asyncio
from typing import Any

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

router = APIRouter(tags=["health"])


@router.get("/healthz", summary="Liveness: the process is up and serving")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


@router.get(
    "/readyz",
    summary="Readiness, per dependency",
    responses={503: {"description": "MongoDB is unreachable; the API cannot serve"}},
)
async def readyz(request: Request) -> JSONResponse:
    """MongoDB is required (503 when down). Redis and the Kafka consumer are
    reported but optional: the API serves correct data without them."""
    from app.main import consumer_state

    state = request.app.state
    try:
        async with asyncio.timeout(state.settings.mongo_server_selection_timeout_ms / 1000 + 0.5):
            await state.repo.ping()
        mongo_ok = True
    except Exception:
        mongo_ok = False
    redis_ok = await state.cache.ping()
    body: dict[str, Any] = {
        "status": "ready" if mongo_ok else "unavailable",
        "mongo": "ok" if mongo_ok else "down",
        "redis": "disabled" if state.cache.state == "disabled" else ("ok" if redis_ok else "down"),
        "cache_circuit": state.cache.state,
        "cache_stats": dict(state.cache.stats),
        "kafka_consumer": consumer_state(request.app).value,
    }
    return JSONResponse(body, status_code=200 if mongo_ok else 503)
