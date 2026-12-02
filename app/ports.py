"""Interfaces between the core logic and the infrastructure.

The core code depends only on these protocols, so it is unit-testable with
in-memory fakes, and the MongoDB driver (PyMongo's async API) is confined
to a single module, app/mongo.py.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Protocol

from app.events import Poison, TaskEvent
from app.models import ChainResponse, Task

if TYPE_CHECKING:
    from app.cache import CacheLookup


class TaskRepository(Protocol):
    async def get(self, task_id: str) -> Task | None: ...

    async def upsert_many(self, events: Sequence[TaskEvent]) -> None:
        """Idempotent: writing the same event again leaves the store unchanged."""

    async def fetch_ancestors(self, first_id: str, *, limit: int) -> list[Task]:
        """The task `first_id` plus its ancestors, at most `limit` tasks in
        total, in no particular order. Empty if `first_id` does not exist.
        Must terminate on cyclic data."""
        ...

    async def ensure_indexes(self) -> None: ...

    async def ping(self) -> None: ...


class DeadLetterSink(Protocol):
    async def send(self, poison: Poison) -> None: ...


class ChainCache(Protocol):
    """Never raises: any failure is a cache miss."""

    @property
    def state(self) -> str: ...

    @property
    def stats(self) -> Mapping[str, int]: ...

    async def get(self, task_id: str) -> CacheLookup: ...

    def set(self, response: ChainResponse, body: bytes, token: str | None) -> None:
        """Fire and forget; conditional on `token` (see CacheLookup)."""

    async def invalidate(self, task_ids: Sequence[str]) -> None: ...

    async def ping(self) -> bool: ...

    async def close(self) -> None: ...
