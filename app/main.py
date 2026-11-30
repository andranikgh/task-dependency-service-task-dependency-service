from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from app import mongo
from app.cache import build_cache
from app.config import Settings
from app.errors import StoreUnavailable
from app.ingest import (
    ConsumerState,
    build_consumer,
    ensure_indexes_with_retry,
    run_ingestion,
    stop_ingestion,
)
from app.log import configure_logging
from app.routes.health import router as health_router
from app.routes.tasks import router as tasks_router

log = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings = Settings()
    configure_logging(settings.log_level, settings.log_json)

    mongo_client = mongo.create_client(settings)
    repo = mongo.create_repository(mongo_client, settings)
    cache = build_cache(settings)
    app.state.settings = settings
    app.state.repo = repo
    app.state.cache = cache

    # Ingestion runs in the background: the API boots and serves reads even
    # when Kafka or Mongo are unreachable.
    consumer = (
        build_consumer(settings, repo, on_written=cache.invalidate)
        if settings.ingest_enabled
        else None
    )
    background = asyncio.create_task(
        run_ingestion(consumer, repo) if consumer else ensure_indexes_with_retry(repo)
    )
    app.state.consumer = consumer
    try:
        yield
    finally:
        if consumer:
            await stop_ingestion(consumer, background)
        else:
            background.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await background
        await cache.close()
        mongo_client.close()


def consumer_state(app: FastAPI) -> ConsumerState:
    consumer = getattr(app.state, "consumer", None)
    return consumer.state if consumer else ConsumerState.DISABLED


async def store_unavailable(request: Request, exc: Exception) -> JSONResponse:
    retry_after = request.app.state.settings.store_retry_after_s
    log.warning("task store unavailable", extra={"path": request.url.path, "error": str(exc)})
    return JSONResponse(
        {"detail": "Task store temporarily unavailable"},
        status_code=503,
        headers={"Retry-After": str(retry_after)},
    )


def create_app() -> FastAPI:
    app = FastAPI(title="Task Dependency Service", lifespan=lifespan)
    app.add_exception_handler(StoreUnavailable, store_unavailable)
    app.include_router(tasks_router)
    app.include_router(health_router)
    return app


app = create_app()
