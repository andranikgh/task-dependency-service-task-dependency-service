from __future__ import annotations

import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import pytest
from httpx import ASGITransport, AsyncClient

from tests.containers import RedisContainer

pytestmark = pytest.mark.integration


@asynccontextmanager
async def app_client(
    *, raise_app_exceptions: bool = True, **env: str
) -> AsyncIterator[AsyncClient]:
    """The real app, lifespan running, with extra env applied for its
    lifetime. The app module is imported lazily so the env is set first."""
    from app.main import app

    old = {k: os.environ.get(k) for k in env}
    os.environ.update(env)
    try:
        async with (
            app.router.lifespan_context(app),
            AsyncClient(
                transport=ASGITransport(app=app, raise_app_exceptions=raise_app_exceptions),
                base_url="http://test",
            ) as client,
        ):
            yield client
    finally:
        for k, v in old.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v


@pytest.fixture(autouse=True)
def _empty_cache(redis_container: RedisContainer) -> None:
    """Integration tests write to Mongo directly (bypassing ingestion and its
    cache invalidation), so every test starts with an empty cache."""
    import redis

    redis.Redis.from_url(redis_container.url()).flushdb()


@pytest.fixture
async def api(service_env: None, mongo_db: object) -> AsyncIterator[AsyncClient]:
    async with app_client() as client:
        yield client
