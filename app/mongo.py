"""MongoDB access. This is the only module that knows about the driver."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import asynccontextmanager
from typing import Any

from pydantic import ValidationError
from pymongo import ASCENDING, AsyncMongoClient, UpdateOne
from pymongo.asynchronous.collection import AsyncCollection
from pymongo.errors import BulkWriteError, ConnectionFailure, ExecutionTimeout, OperationFailure

from app.config import Settings
from app.errors import IndexBuildBlocked, StoreUnavailable
from app.events import TaskEvent
from app.models import Task

log = logging.getLogger(__name__)

_INDEX_BUILD_TIMEOUT_S = 120.0
# The aggregation result exceeded the 16 MB document limit or the
# $graphLookup memory limit (large titles in one segment).
_RESULT_TOO_LARGE = {10334, 17419, 40099}
# Index-build failures that waiting cannot fix: duplicate keys in existing
# data, conflicting index options/specs, missing privileges.
_PERMANENT_INDEX_ERRORS = {11000, 85, 86, 13}
_DUPLICATE_KEY = 11000
_TASK_FIELDS = {"_id": 0, "id": 1, "title": 1, "parent_task_id": 1}

MongoClient = AsyncMongoClient[dict[str, Any]]
TaskCollection = AsyncCollection[dict[str, Any]]


def _upsert(e: TaskEvent, *, upsert: bool) -> UpdateOne:
    fields: dict[str, Any] = {"id": e.id, "title": e.title, "parent_task_id": e.parent_task_id}
    flt: dict[str, Any] = {"id": e.id}
    if e.version is not None:
        fields["version"] = e.version
        flt["$or"] = [{"version": {"$lt": e.version}}, {"version": {"$exists": False}}]
    return UpdateOne(flt, {"$set": fields}, upsert=upsert)


def _valid_task(doc: dict[str, Any]) -> Task | None:
    """Documents written by another writer may not match the schema. One bad
    ancestor must not fail every descendant's chain: it is skipped (so the
    chain reports missing_ancestor at that point) and logged loudly."""
    try:
        return Task.model_validate(doc)
    except ValidationError as exc:
        log.error(
            "invalid task document skipped",
            extra={"task_id": doc.get("id"), "error": str(exc)[:500]},
        )
        return None


@asynccontextmanager
async def _unavailable_on_outage(timeout_s: float) -> AsyncIterator[None]:
    """Outage errors become StoreUnavailable (HTTP 503): no server reachable,
    network or server-side timeouts, and our own hard deadline.

    The deadline is enforced here as well as by the driver's timeoutMS,
    because concurrent operations against an unreachable server can
    overrun timeoutMS inside the driver."""
    try:
        async with asyncio.timeout(timeout_s):
            yield
    except (ConnectionFailure, ExecutionTimeout, TimeoutError) as exc:
        raise StoreUnavailable(str(exc) or "operation timed out") from exc


async def close_fully(client: MongoClient) -> None:
    """Close a client even if the caller is cancelled meanwhile (e.g. the
    API cancelling a background index build at shutdown). close() ends
    server sessions over the network before it releases sockets and monitor
    tasks; interrupting it would leak them. It is bounded by the client's
    own timeouts, so waiting for it cannot hang shutdown."""
    closing = asyncio.ensure_future(client.close())
    try:
        await asyncio.shield(closing)
    except asyncio.CancelledError:
        await closing
        raise


def create_client(settings: Settings, *, operation_timeout: bool = True) -> MongoClient:
    """`operation_timeout=False` omits the per-operation cap (timeoutMS), which
    the driver also sends to the server as maxTimeMS: needed for index builds,
    which legitimately take longer than any request."""
    extra: dict[str, Any] = {"timeoutMS": settings.mongo_timeout_ms} if operation_timeout else {}
    return AsyncMongoClient(
        settings.mongodb_url,
        **extra,
        serverSelectionTimeoutMS=settings.mongo_server_selection_timeout_ms,
        connectTimeoutMS=settings.mongo_connect_timeout_ms,
        socketTimeoutMS=settings.mongo_socket_timeout_ms,
    )


def create_repository(client: MongoClient, settings: Settings) -> MongoTaskRepository:
    return MongoTaskRepository(
        tasks_collection(client, settings),
        timeout_s=settings.mongo_timeout_ms / 1000,
        index_client=lambda: create_client(settings, operation_timeout=False),
    )


def tasks_collection(client: MongoClient, settings: Settings) -> TaskCollection:
    return client[settings.mongodb_db][settings.mongodb_collection]


class MongoTaskRepository:
    """Tasks are keyed by the `id` field (unique index), not `_id`. That keeps
    the existing endpoint and the documented collection shape unchanged."""

    def __init__(
        self,
        collection: TaskCollection,
        *,
        timeout_s: float = 2.0,
        index_client: Callable[[], MongoClient] | None = None,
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
        a duplicate document can never be created.

        Versioned events only apply over a lower (or absent) stored version.
        When a newer version is stored, the filter does not match, the upsert
        tries to insert, and the unique index rejects it (E11000). Those ops are
        re-checked as plain updates: a match means it was a race on a new id
        (the write applies), no match means the event is stale (dropped).
        """
        if not events:
            return
        ops = [_upsert(e, upsert=True) for e in events]
        async with _unavailable_on_outage(self._timeout_s):
            try:
                await self._col.bulk_write(ops, ordered=False)
            except BulkWriteError as exc:
                errors = exc.details.get("writeErrors", [])
                if any(err.get("code") != _DUPLICATE_KEY for err in errors):
                    raise
                recheck = [events[err["index"]] for err in errors]
                result = await self._col.bulk_write(
                    [_upsert(e, upsert=False) for e in recheck], ordered=False
                )
                stale = len(recheck) - result.matched_count
                if stale:
                    log.info(
                        "stale versioned events ignored",
                        extra={"count": stale, "task_ids": [e.id for e in recheck][:20]},
                    )

    async def fetch_ancestors(self, first_id: str, *, limit: int) -> list[Task]:
        """One round trip: `$match` the first task by `id`, then `$graphLookup`
        up to `limit - 1` further ancestors through the unique `id` index.

        `$graphLookup` visits each node once, so it terminates on cycles; it
        returns ancestors in no guaranteed order (the caller orders them).

        The whole segment comes back as one document, so very large titles
        can exceed MongoDB's 16 MB document (or graph memory) limit. The
        segment is then halved and retried, down to a single task, instead of
        failing the request.
        """
        while limit > 1:
            try:
                return await self._fetch_segment(first_id, limit)
            except OperationFailure as exc:
                if exc.code not in _RESULT_TOO_LARGE:
                    raise
                log.warning(
                    "ancestor segment too large; halving",
                    extra={"task_id": first_id, "limit": limit, "code": exc.code},
                )
                limit //= 2
        if limit == 1:
            t = await self.get(first_id)
            return [t] if t else []
        return []

    async def _fetch_segment(self, first_id: str, limit: int) -> list[Task]:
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
            cursor = await self._col.aggregate(pipeline)
            docs = await cursor.to_list(None)
        if not docs:
            return []
        head = docs[0]
        ancestors = head.pop("ancestors", [])
        return [t for t in map(_valid_task, (head, *ancestors)) if t is not None]

    async def ensure_indexes(self) -> None:
        # Building the index on a large existing collection takes far longer
        # than a request: use a short-lived client without the per-operation
        # cap, under a generous deadline of our own.
        client = self._index_client() if self._index_client else None
        col = client[self._col.database.name][self._col.name] if client is not None else self._col
        try:
            async with _unavailable_on_outage(_INDEX_BUILD_TIMEOUT_S):
                await col.create_index([("id", ASCENDING)], unique=True, name="uniq_id")
        except OperationFailure as exc:
            if exc.code in _PERMANENT_INDEX_ERRORS:
                raise IndexBuildBlocked(f"{exc.code}: {exc.details or exc}") from exc
            raise
        finally:
            if client is not None:
                await close_fully(client)

    async def ping(self) -> None:
        async with _unavailable_on_outage(self._timeout_s):
            await self._col.database.command("ping")
