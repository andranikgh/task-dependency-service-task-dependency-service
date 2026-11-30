from __future__ import annotations

from collections.abc import AsyncIterator

import pytest
from httpx import ASGITransport, AsyncClient

pytestmark = pytest.mark.integration


@pytest.fixture
async def api(service_env: None, mongo_db: object) -> AsyncIterator[AsyncClient]:
    """HTTP client for the real app with its lifespan running, wired to the
    test containers. The app is imported lazily so the env is set first."""
    from app.main import app

    async with (
        app.router.lifespan_context(app),
        AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client,
    ):
        yield client
