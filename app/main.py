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
    build_consumer,
    ensure_indexes_with_retry,
    run_ingestion,
    stop_ingestion,
    watch_ingestion,
)
from app.log import configure_logging
from app.routes.health import router as health_router
from app.routes.tasks import router as tasks_router
from app.state import AppState, app_state

log = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings = Settings()
    configure_logging(settings.log_level, settings.log_json)

    mongo_client = mongo.create_client(settings)
    repo = mongo.create_repository(mongo_client, settings)
    cache = build_cache(settings)
    consumer = (
        build_consumer(settings, repo, on_written=cache.invalidate)
        if settings.ingest_enabled
        else None
    )
    state = AppState(settings=settings, repo=repo, cache=cache, consumer=consumer)
    app.state.services = state

    def index_ready() -> None:
        state.indexes.ready = True
        state.indexes.last_error = None

    # Background work: the API boots and serves reads even when Kafka or Mongo
    # are unreachable. Ingestion starts once the unique index exists.
    background: asyncio.Task[object]
    if consumer is not None:
        background = asyncio.create_task(run_ingestion(consumer, repo, on_index_ready=index_ready))
        watch_ingestion(consumer, background)
    else:
        background = asyncio.create_task(
            ensure_indexes_with_retry(repo, on_error=state.indexes.failed, on_ready=index_ready)
        )
    try:
        yield
    finally:
        try:
            if consumer is not None:
                await stop_ingestion(consumer, background, settings.ingest_shutdown_timeout_s)
            else:
                background.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await background
        finally:
            await cache.close()
            await mongo_client.close()


async def store_unavailable(request: Request, exc: Exception) -> JSONResponse:
    retry_after = app_state(request.app).settings.store_retry_after_s
    log.warning("task store unavailable", extra={"path": request.url.path, "error": str(exc)})
    return JSONResponse(
        {"detail": "Task store temporarily unavailable"},
        status_code=503,
        headers={"Retry-After": str(retry_after)},
    )


async def unexpected_error(request: Request, exc: Exception) -> JSONResponse:
    """Anything unforeseen: a JSON body without internals, and a full log."""
    log.error("unhandled error", exc_info=exc, extra={"path": request.url.path})
    return JSONResponse({"detail": "Internal server error"}, status_code=500)


def create_app() -> FastAPI:
    settings = Settings()
    configure_logging(settings.log_level, settings.log_json)
    app = FastAPI(title="Task Dependency Service", lifespan=lifespan)
    app.add_exception_handler(StoreUnavailable, store_unavailable)
    app.add_exception_handler(Exception, unexpected_error)
    app.include_router(tasks_router)
    app.include_router(health_router)
    return app


app = create_app()
