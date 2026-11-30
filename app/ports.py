"""Interfaces between the core logic and the infrastructure.

The core code depends only on these protocols, so it is unit-testable with
in-memory fakes, and swapping the MongoDB driver (e.g. Motor -> PyMongo
async) touches a single module.
"""

from __future__ import annotations

from typing import Protocol

from app.models import Task


class TaskRepository(Protocol):
    async def get(self, task_id: str) -> Task | None: ...

    async def ensure_indexes(self) -> None: ...

    async def ping(self) -> None: ...
