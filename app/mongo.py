"""MongoDB access. This is the only module that knows about the driver."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import asynccontextmanager
from typing import Any

from motor.motor_asyncio import AsyncIOMotorClient, AsyncIOMotorCollection
from pymongo import ASCENDING, UpdateOne
from pymongo.errors import ConnectionFailure, ExecutionTimeout

from app.config import Settings
from app.errors import StoreUnavailable
from app.events import TaskEvent
from app.models import Task

_INDEX_BUILD_TIMEOUT_S = 120.0
_TASK_FIELDS = {"_id": 0, "id": 1, "title": 1, "parent_task_id": 1}


@asynccontextmanager
async def _unavailable_on_outage(timeout_s: float) -> AsyncIterator[None]:
    """Outage errors become StoreUnavailable (HTTP 503): no server reachable,
    network or server-side timeouts, and our own hard deadline.

    The deadline is enforced here as well as by the driver's timeoutMS,
    because concurrent operations against an unreachable server were
    measured to take up to ~1.75x timeoutMS inside the driver."""
    try:
        async with asyncio.timeout(timeout_s):
            yield
    except (ConnectionFailure, ExecutionTimeout, TimeoutError) as exc:
        raise StoreUnavailable(str(exc) or "operation timed out") from exc


def create_client(
    settings: Settings, *, operation_timeout: bool = True
) -> AsyncIOMotorClient[dict[str, Any]]:
    """`operation_timeout=False` omits the per-operation cap (timeoutMS), which
    the driver also sends to the server as maxTimeMS: needed for index builds,
    which legitimately take longer than any request."""
    extra: dict[str, Any] = {"timeoutMS": settings.mongo_timeout_ms} if operation_timeout else {}
    return AsyncIOMotorClient(
        settings.mongodb_url,
        **extra,
        serverSelectionTimeoutMS=settings.mongo_server_selection_timeout_ms,
        connectTimeoutMS=settings.mongo_connect_timeout_ms,
        socketTimeoutMS=settings.mongo_socket_timeout_ms,
    )


def create_repository(
    client: AsyncIOMotorClient[dict[str, Any]], settings: Settings
) -> MongoTaskRepository:
    return MongoTaskRepository(
        tasks_collection(client, settings),
        timeout_s=settings.mongo_timeout_ms / 1000,
        index_client=lambda: create_client(settings, operation_timeout=False),
    )


def tasks_collection(
    client: AsyncIOMotorClient[dict[str, Any]], settings: Settings
) -> AsyncIOMotorCollection[dict[str, Any]]:
    return client[settings.mongodb_db][settings.mongodb_collection]


class MongoTaskRepository:
    """Tasks are keyed by the `id` field (unique index), not `_id`. That keeps
    the existing endpoint and the documented collection shape unchanged."""

    def __init__(
        self,
        collection: AsyncIOMotorCollection[dict[str, Any]],
        *,
        timeout_s: float = 2.0,
        index_client: Callable[[], AsyncIOMotorClient[dict[str, Any]]] | None = None,
    ) -> None:
        self._col = collection
        self._timeout_s = timeout_s
        self._index_client = index_client

    async def get(self, task_id: str) -> Task | None:
        async with _unavailable_on_outage(self._timeout_s):
            doc = await self._col.find_one({"id": task_id}, _TASK_FIELDS)
        return Task.model_validate(doc) if doc else None

    async def upsert_many(self, events: Sequence[TaskEvent]) -> None:
        """One unordered bulk write of idempotent upserts keyed by `id`.

        The caller deduplicates ids within a batch, so the order of operations
        inside the bulk write does not matter. The unique index on `id` means
        concurrent upserts of the same new id can never create a duplicate:
        the loser of the race gets E11000, which the server retries as an
        update (MongoDB >= 4.2; covered by an integration test).
        """
        if not events:
            return
        ops = [
            UpdateOne(
                {"id": e.id},
                {"$set": {"id": e.id, "title": e.title, "parent_task_id": e.parent_task_id}},
                upsert=True,
            )
            for e in events
        ]
        async with _unavailable_on_outage(self._timeout_s):
            await self._col.bulk_write(ops, ordered=False)

    async def fetch_ancestors(self, first_id: str, *, limit: int) -> list[Task]:
        """One round trip: `$match` the first task by `id`, then `$graphLookup`
        up to `limit - 1` further ancestors through the unique `id` index.

        `$graphLookup` visits each node once, so it terminates on cycles; it
        returns ancestors in no guaranteed order (the caller orders them).
        `limit` is bounded by the configured segment size, which keeps the
        result far below the 16 MB document limit.
        """
        if limit < 1:
            return []
        if limit == 1:
            t = await self.get(first_id)
            return [t] if t else []
        pipeline: list[dict[str, Any]] = [
            {"$match": {"id": first_id}},
            {
                "$graphLookup": {
                    "from": self._col.name,
                    "startWith": "$parent_task_id",
                    "connectFromField": "parent_task_id",
                    "connectToField": "id",
                    "as": "ancestors",
                    "maxDepth": limit - 2,
                }
            },
            {
                "$project": {
                    "_id": 0,
                    "id": 1,
                    "title": 1,
                    "parent_task_id": 1,
                    "ancestors.id": 1,
                    "ancestors.title": 1,
                    "ancestors.parent_task_id": 1,
                }
            },
        ]
        async with _unavailable_on_outage(self._timeout_s):
            docs = await self._col.aggregate(pipeline).to_list(None)
        if not docs:
            return []
        head = docs[0]
        ancestors = head.pop("ancestors", [])
        return [Task.model_validate(d) for d in (head, *ancestors)]

    async def ensure_indexes(self) -> None:
        # Building the index on a large existing collection takes far longer
        # than a request: use a short-lived client without the per-operation
        # cap, under a generous deadline of our own.
        client = self._index_client() if self._index_client else None
        col = client[self._col.database.name][self._col.name] if client is not None else self._col
        try:
            async with _unavailable_on_outage(_INDEX_BUILD_TIMEOUT_S):
                await col.create_index([("id", ASCENDING)], unique=True, name="uniq_id")
        finally:
            if client is not None:
                client.close()

    async def ping(self) -> None:
        async with _unavailable_on_outage(self._timeout_s):
            await self._col.database.command("ping")
