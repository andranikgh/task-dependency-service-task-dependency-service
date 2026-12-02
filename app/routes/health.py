from __future__ import annotations

import asyncio
from typing import Any

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from app.state import app_state

router = APIRouter(tags=["health"])


@router.get("/healthz", summary="Liveness: the process is up and serving")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


@router.get(
    "/readyz",
    summary="Readiness, per dependency",
    responses={503: {"description": "MongoDB unreachable, or the unique index is not built"}},
)
async def readyz(request: Request) -> JSONResponse:
    """Ready = MongoDB reachable **and** the unique `id` index built (without
    it every lookup would be a collection scan). Redis and the Kafka consumer
    are reported but optional: reads stay correct without them."""
    state = app_state(request.app)
    try:
        async with asyncio.timeout(state.settings.mongo_timeout_ms / 1000 + 0.5):
            await state.repo.ping()
        mongo_ok = True
    except Exception:
        mongo_ok = False
    redis_ok = await state.cache.ping()
    ready = mongo_ok and state.indexes.ready
    consumer: dict[str, Any] = (
        state.consumer.status() if state.consumer is not None else {"state": "disabled"}
    )
    body: dict[str, Any] = {
        "status": "ready" if ready else "unavailable",
        "mongo": "ok" if mongo_ok else "down",
        "indexes": "ready" if state.indexes.ready else "pending",
        "indexes_error": state.indexes.last_error,
        "redis": "disabled" if state.cache.state == "disabled" else ("ok" if redis_ok else "down"),
        "cache_circuit": state.cache.state,
        "cache_stats": dict(state.cache.stats),
        "kafka_consumer": consumer,
    }
    return JSONResponse(body, status_code=200 if ready else 503)
