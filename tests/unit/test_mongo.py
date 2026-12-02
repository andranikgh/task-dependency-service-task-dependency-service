"""MongoTaskRepository behaviour that needs no server."""

from __future__ import annotations

import asyncio
import contextlib
from typing import Any, cast

from app.mongo import MongoClient, MongoTaskRepository, TaskCollection


class _Collection:
    name = "tasks"

    def __init__(self) -> None:
        self.database = self

    def __getitem__(self, name: str) -> _Collection:
        return self

    async def create_index(self, *args: Any, **kwargs: Any) -> str:
        return "uniq_id"


class _SlowClosingClient:
    """Closing takes a while (PyMongo's close() ends server sessions over
    the network before it marks the client closed)."""

    def __init__(self) -> None:
        self.closing = asyncio.Event()
        self.release = asyncio.Event()
        self.closed = False

    def __getitem__(self, name: str) -> _Collection:
        return _Collection()

    async def close(self) -> None:
        self.closing.set()
        await self.release.wait()
        self.closed = True


async def test_index_client_is_fully_closed_even_if_cancelled_while_closing() -> None:
    """The API cancels the background index build at shutdown. A cancel that
    lands during close() must not leave the short-lived client half-closed
    (leaked sockets and monitor tasks, and an 'Unclosed AsyncMongoClient'
    ResourceWarning)."""
    client = _SlowClosingClient()
    repo = MongoTaskRepository(
        cast(TaskCollection, _Collection()), index_client=lambda: cast(MongoClient, client)
    )

    task = asyncio.create_task(repo.ensure_indexes())
    await client.closing.wait()
    task.cancel()
    await asyncio.sleep(0)
    client.release.set()
    with contextlib.suppress(asyncio.CancelledError):
        await task

    assert task.cancelled()
    assert client.closed
