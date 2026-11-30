"""MongoDB access. This is the only module that knows about the driver."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from motor.motor_asyncio import AsyncIOMotorClient, AsyncIOMotorCollection
from pymongo import ASCENDING, UpdateOne

from app.config import Settings
from app.events import TaskEvent
from app.models import Task

_TASK_FIELDS = {"_id": 0, "id": 1, "title": 1, "parent_task_id": 1}


def create_client(settings: Settings) -> AsyncIOMotorClient[dict[str, Any]]:
    return AsyncIOMotorClient(
        settings.mongodb_url,
        serverSelectionTimeoutMS=settings.mongo_server_selection_timeout_ms,
        connectTimeoutMS=settings.mongo_connect_timeout_ms,
        socketTimeoutMS=settings.mongo_socket_timeout_ms,
    )


def tasks_collection(
    client: AsyncIOMotorClient[dict[str, Any]], settings: Settings
) -> AsyncIOMotorCollection[dict[str, Any]]:
    return client[settings.mongodb_db][settings.mongodb_collection]


class MongoTaskRepository:
    """Tasks are keyed by the `id` field (unique index), not `_id`. That keeps
    the existing endpoint and the documented collection shape unchanged."""

    def __init__(self, collection: AsyncIOMotorCollection[dict[str, Any]]) -> None:
        self._col = collection

    async def get(self, task_id: str) -> Task | None:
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
        docs = await self._col.aggregate(pipeline).to_list(None)
        if not docs:
            return []
        head = docs[0]
        ancestors = head.pop("ancestors", [])
        return [Task.model_validate(d) for d in (head, *ancestors)]

    async def ensure_indexes(self) -> None:
        await self._col.create_index([("id", ASCENDING)], unique=True, name="uniq_id")

    async def ping(self) -> None:
        await self._col.database.command("ping")
