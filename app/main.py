from __future__ import annotations

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import redis.asyncio as redis
from fastapi import FastAPI

from app import mongo
from app.config import Settings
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
    try:
        await repo.ensure_indexes()
    except Exception:
        # The API must still boot (and serve) while Mongo is unreachable.
        log.warning("could not ensure Mongo indexes at startup", exc_info=True)
    try:
        yield
    finally:
        await redis_client.aclose()
        mongo_client.close()


def create_app() -> FastAPI:
    app = FastAPI(title="Task Dependency Service", lifespan=lifespan)
    app.include_router(tasks_router)
    return app


app = create_app()
