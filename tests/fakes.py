"""In-memory stand-ins for the ports, for fast unit tests."""

from __future__ import annotations

import asyncio
import random
from collections.abc import Callable, Sequence

from app.events import Poison, TaskEvent
from app.models import Task


class InMemoryRepo:
    def __init__(self) -> None:
        self.tasks: dict[str, Task] = {}
        self.versions: dict[str, int] = {}
        self.upsert_calls = 0
        self.fetch_calls = 0
        self._rng = random.Random(0)

    def add(self, task_id: str, parent: str | None = None, title: str | None = None) -> Task:
        task = Task(id=task_id, title=title or task_id.upper(), parent_task_id=parent)
        self.tasks[task_id] = task
        return task

    async def get(self, task_id: str) -> Task | None:
        return self.tasks.get(task_id)

    async def upsert_many(self, events: Sequence[TaskEvent]) -> None:
        """Same semantics as MongoTaskRepository, versions included."""
        self.upsert_calls += 1
        for e in events:
            stored = self.versions.get(e.id)
            if e.version is not None and stored is not None and e.version <= stored:
                continue  # stale versioned event
            self.tasks[e.id] = Task(id=e.id, title=e.title, parent_task_id=e.parent_task_id)
            if e.version is not None:
                self.versions[e.id] = e.version

    async def fetch_ancestors(self, first_id: str, *, limit: int) -> list[Task]:
        """Same contract as the Mongo version, including "no particular
        order": the result is shuffled so callers cannot depend on it."""
        out: list[Task] = []
        seen: set[str] = set()
        cur: str | None = first_id
        while cur is not None and cur not in seen and len(out) < limit:
            task = self.tasks.get(cur)
            if task is None:
                break
            out.append(task)
            seen.add(cur)
            cur = task.parent_task_id
        self.fetch_calls += 1
        self._rng.shuffle(out)
        return out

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


async def wait_until(cond: Callable[[], bool], within_s: float = 5.0) -> None:
    """Poll a condition in tests (event-driven waiting is not available on the
    fakes); fails loudly instead of hanging."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + within_s
    while not cond():
        if loop.time() > deadline:
            raise AssertionError("condition not met in time")
        await asyncio.sleep(0.001)
