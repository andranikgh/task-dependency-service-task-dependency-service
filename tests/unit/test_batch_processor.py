from __future__ import annotations

import json
from collections.abc import Sequence

import pytest

from app.events import Record
from app.ingest import BatchProcessor
from tests.fakes import FlakyRepo, InMemoryRepo, ListDLQ


def records(*values: object) -> list[Record]:
    return [
        Record("tasks.events", 0, i, None, v if isinstance(v, bytes) else json.dumps(v).encode())
        for i, v in enumerate(values)
    ]


def processor(repo: InMemoryRepo, dlq: ListDLQ, **kw: object) -> BatchProcessor:
    opts: dict[str, object] = {"attempts": 3, "base_s": 0.0, "max_s": 0.0} | kw
    return BatchProcessor(repo, dlq, **opts)  # type: ignore[arg-type]


async def test_valid_events_are_upserted_and_poison_dead_lettered() -> None:
    repo, dlq = InMemoryRepo(), ListDLQ()

    await processor(repo, dlq).process(records({"id": "a", "title": "A"}, b"garbage"))

    assert set(repo.tasks) == {"a"}
    assert [p.record.offset for p in dlq.sent] == [1]


async def test_transient_write_failure_is_retried() -> None:
    repo, dlq = FlakyRepo(failures=2), ListDLQ()

    await processor(repo, dlq).process(records({"id": "a", "title": "A"}))

    assert "a" in repo.tasks
    assert repo.upsert_calls == 3


async def test_write_failure_after_all_retries_raises_so_batch_is_not_committed() -> None:
    repo, dlq = FlakyRepo(failures=10), ListDLQ()

    with pytest.raises(ConnectionError):
        await processor(repo, dlq).process(records({"id": "a", "title": "A"}))

    assert repo.tasks == {}
    assert repo.upsert_calls == 3


async def test_dead_letter_failure_is_retried_then_raises() -> None:
    repo = InMemoryRepo()
    recovers = ListDLQ(failures=2)

    await processor(repo, recovers).process(records(b"bad"))
    assert [p.record.value for p in recovers.sent] == [b"bad"]

    with pytest.raises(ConnectionError):
        await processor(repo, ListDLQ(failures=10)).process(records(b"bad"))


async def test_post_write_hook_gets_ids_and_its_failure_never_fails_ingest() -> None:
    seen: list[Sequence[str]] = []

    async def hook(ids: Sequence[str]) -> None:
        seen.append(ids)
        raise RuntimeError("cache down")

    repo = InMemoryRepo()
    await processor(repo, ListDLQ(), on_written=hook).process(records({"id": "a", "title": "A"}))

    assert seen == [["a"]]
    assert "a" in repo.tasks
