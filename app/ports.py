"""Interfaces between the core logic and the infrastructure.

The core code depends only on these protocols, so it is unit-testable with
in-memory fakes, and swapping the MongoDB driver (e.g. Motor -> PyMongo
async) touches a single module.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Protocol

from app.events import Poison, TaskEvent
from app.models import Task


class TaskRepository(Protocol):
    async def get(self, task_id: str) -> Task | None: ...

    async def upsert_many(self, events: Sequence[TaskEvent]) -> None:
        """Idempotent: writing the same event again leaves the store unchanged."""

    async def ensure_indexes(self) -> None: ...

    async def ping(self) -> None: ...


class DeadLetterSink(Protocol):
    async def send(self, poison: Poison) -> None: ...
