"""In-memory stand-ins for the ports, for fast unit tests."""

from __future__ import annotations

from collections.abc import Sequence

from app.events import Poison, TaskEvent
from app.models import Task


class InMemoryRepo:
    def __init__(self) -> None:
        self.tasks: dict[str, Task] = {}
        self.upsert_calls = 0

    async def get(self, task_id: str) -> Task | None:
        return self.tasks.get(task_id)

    async def upsert_many(self, events: Sequence[TaskEvent]) -> None:
        self.upsert_calls += 1
        for e in events:
            self.tasks[e.id] = Task(id=e.id, title=e.title, parent_task_id=e.parent_task_id)

    async def ensure_indexes(self) -> None:
        pass

    async def ping(self) -> None:
        pass


class FlakyRepo(InMemoryRepo):
    """Fails the first `failures` upserts with a transient error."""

    def __init__(self, failures: int) -> None:
        super().__init__()
        self.failures = failures

    async def upsert_many(self, events: Sequence[TaskEvent]) -> None:
        if self.failures > 0:
            self.failures -= 1
            self.upsert_calls += 1
            raise ConnectionError("mongo blip")
        await super().upsert_many(events)


class ListDLQ:
    def __init__(self, failures: int = 0) -> None:
        self.sent: list[Poison] = []
        self.failures = failures

    async def send(self, poison: Poison) -> None:
        if self.failures > 0:
            self.failures -= 1
            raise ConnectionError("kafka blip")
        self.sent.append(poison)
