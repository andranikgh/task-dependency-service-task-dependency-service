"""Property: for any stream of valid events (with duplicates, in any order,
split into any batches) the stored state equals "last event per id"."""

from __future__ import annotations

import asyncio
import itertools
import json

from hypothesis import given, settings
from hypothesis import strategies as st

from app.events import Record
from app.ingest import BatchProcessor
from tests.fakes import InMemoryRepo, ListDLQ

ids = st.sampled_from([f"t{i}" for i in range(8)])
events = st.fixed_dictionaries(
    {"id": ids, "title": st.text(max_size=5), "parent_task_id": st.one_of(st.none(), ids)}
)


@settings(max_examples=300, deadline=None)
@given(stream=st.lists(events, max_size=40), cuts=st.lists(st.integers(0, 40), max_size=6))
def test_any_order_any_duplicates_any_batching_converges(
    stream: list[dict[str, object]], cuts: list[int]
) -> None:
    repo = InMemoryRepo()
    proc = BatchProcessor(repo, ListDLQ(), attempts=1, base_s=0, max_s=0)
    recs = [Record("t", 0, i, None, json.dumps(e).encode()) for i, e in enumerate(stream)]
    bounds = sorted({0, len(recs), *(c for c in cuts if c <= len(recs))})

    async def run() -> None:
        for lo, hi in itertools.pairwise(bounds):
            await proc.process(recs[lo:hi])

    asyncio.run(run())

    expected = {e["id"]: (e["title"], e["parent_task_id"]) for e in stream}
    assert {k: (t.title, t.parent_task_id) for k, t in repo.tasks.items()} == expected


@settings(max_examples=200, deadline=None)
@given(stream=st.lists(events, min_size=1, max_size=30), times=st.integers(1, 4))
def test_replaying_the_whole_stream_changes_nothing(
    stream: list[dict[str, object]], times: int
) -> None:
    async def ingest(n: int) -> dict[str, tuple[str, str | None]]:
        repo = InMemoryRepo()
        proc = BatchProcessor(repo, ListDLQ(), attempts=1, base_s=0, max_s=0)
        recs = [Record("t", 0, i, None, json.dumps(e).encode()) for i, e in enumerate(stream)]
        for _ in range(n):
            await proc.process(recs)
        return {k: (t.title, t.parent_task_id) for k, t in repo.tasks.items()}

    assert asyncio.run(ingest(1)) == asyncio.run(ingest(times))


versioned = st.fixed_dictionaries(
    {
        "id": ids,
        "title": st.text(max_size=5),
        "parent_task_id": st.one_of(st.none(), ids),
        "version": st.integers(0, 3),  # small range: ties are frequent
    }
)


@settings(max_examples=300, deadline=None)
@given(stream=st.lists(versioned, max_size=40), cuts=st.lists(st.integers(0, 40), max_size=6))
def test_versioned_stream_converges_to_the_highest_version_per_id(
    stream: list[dict[str, object]], cuts: list[int]
) -> None:
    """Old versions replayed in any order, any batching, never win."""
    repo = InMemoryRepo()
    proc = BatchProcessor(repo, ListDLQ(), attempts=1, base_s=0, max_s=0)
    recs = [Record("t", 0, i, None, json.dumps(e).encode()) for i, e in enumerate(stream)]
    bounds = sorted({0, len(recs), *(c for c in cuts if c <= len(recs))})

    async def run() -> None:
        for lo, hi in itertools.pairwise(bounds):
            await proc.process(recs[lo:hi])

    asyncio.run(run())

    best: dict[object, dict[str, object]] = {}
    for e in stream:  # highest version wins; a tie keeps the earlier event
        if e["id"] not in best or e["version"] > best[e["id"]]["version"]:  # type: ignore[operator]
            best[e["id"]] = e
    expected = {k: (e["title"], e["parent_task_id"]) for k, e in best.items()}
    assert {k: (t.title, t.parent_task_id) for k, t in repo.tasks.items()} == expected
