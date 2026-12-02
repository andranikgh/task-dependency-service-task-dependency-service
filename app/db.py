"""Module-level clients for code that imports `mongo_client`, `db`,
`tasks_collection` or `redis_client` from here.

The application itself does not use them: it creates its clients in the
FastAPI lifespan (see app.main). These are created lazily on first access,
not at import time, with the same configured timeouts.
"""

from __future__ import annotations

from typing import Any

import redis.asyncio as redis

from app import mongo
from app.config import get_settings

_cache: dict[str, Any] = {}


def __getattr__(name: str) -> Any:
    if name in _cache:
        return _cache[name]
    settings = get_settings()
    if name == "mongo_client":
        value: Any = mongo.create_client(settings)
    elif name == "db":
        value = __getattr__("mongo_client")[settings.mongodb_db]
    elif name == "tasks_collection":
        value = __getattr__("db")[settings.mongodb_collection]
    elif name == "redis_client":
        value = redis.from_url(
            settings.redis_url,
            decode_responses=True,
            socket_timeout=settings.redis_socket_timeout_s,
            socket_connect_timeout=settings.redis_connect_timeout_s,
        )
    else:
        raise AttributeError(name)
    _cache[name] = value
    return value
