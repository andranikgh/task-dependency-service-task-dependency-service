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
