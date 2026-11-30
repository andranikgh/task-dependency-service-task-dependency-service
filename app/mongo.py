"""MongoDB access. This is the only module that knows about the driver."""

from __future__ import annotations

from typing import Any

from motor.motor_asyncio import AsyncIOMotorClient, AsyncIOMotorCollection
from pymongo import ASCENDING

from app.config import Settings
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

    async def ensure_indexes(self) -> None:
        await self._col.create_index([("id", ASCENDING)], unique=True, name="uniq_id")

    async def ping(self) -> None:
        await self._col.database.command("ping")
