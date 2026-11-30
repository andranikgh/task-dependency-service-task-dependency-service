from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import redis.asyncio as redis
from fastapi import FastAPI

from app import mongo
from app.config import Settings
from app.ingest import (
    ConsumerState,
    build_consumer,
    ensure_indexes_with_retry,
    run_ingestion,
    stop_ingestion,
)
from app.log import configure_logging
from app.routes.tasks import router as tasks_router

log = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings = Settings()
    configure_logging(settings.log_level, settings.log_json)

    mongo_client = mongo.create_client(settings)
    repo = mongo.MongoTaskRepository(mongo.tasks_collection(mongo_client, settings))
    redis_client = redis.from_url(
        settings.redis_url,
        socket_timeout=settings.redis_socket_timeout_s,
        socket_connect_timeout=settings.redis_connect_timeout_s,
    )
    app.state.settings = settings
    app.state.repo = repo
    app.state.redis = redis_client

    # Ingestion runs in the background: the API boots and serves reads even
    # when Kafka or Mongo are unreachable.
    consumer = build_consumer(settings, repo) if settings.ingest_enabled else None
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
        await redis_client.aclose()
        mongo_client.close()


def consumer_state(app: FastAPI) -> ConsumerState:
    consumer = getattr(app.state, "consumer", None)
    return consumer.state if consumer else ConsumerState.DISABLED


def create_app() -> FastAPI:
    app = FastAPI(title="Task Dependency Service", lifespan=lifespan)
    app.include_router(tasks_router)
    return app


app = create_app()
