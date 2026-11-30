"""Backwards-compatible module-level clients.

The application no longer uses these: it creates its clients in the FastAPI
lifespan (see app.main). They remain for any code or harness that imports
`mongo_client`, `db`, `tasks_collection` or `redis_client` from here. They
are now created lazily on first access instead of at import time, using the
same configured timeouts.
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
