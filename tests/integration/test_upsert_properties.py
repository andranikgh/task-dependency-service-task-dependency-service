"""Property against the real MongoDB repository: any stream of events, with
duplicates, in any order and any batching, leaves exactly "last event per id"
in the collection, and never a duplicate document."""

from __future__ import annotations

import asyncio
import itertools
from typing import Any

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from app import mongo
from app.config import Settings
from app.events import plan_batch
from tests.unit.test_events import rec

pytestmark = pytest.mark.integration

ids = st.sampled_from([f"p{i}" for i in range(6)])
events = st.fixed_dictionaries(
    {"id": ids, "title": st.text(max_size=4), "parent_task_id": st.one_of(st.none(), ids)}
)


@settings(max_examples=40, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(stream=st.lists(events, max_size=25), cuts=st.lists(st.integers(0, 25), max_size=4))
def test_real_store_converges_to_last_event_per_id(
    mongo_url: str, stream: list[dict[str, Any]], cuts: list[int]
) -> None:
    async def run() -> dict[str, Any]:
        s = Settings(_env_file=None, mongodb_url=mongo_url, mongodb_collection="prop_tasks")
        client = mongo.create_client(s)
        col = mongo.tasks_collection(client, s)
        try:
            await col.delete_many({})
            repo = mongo.MongoTaskRepository(col)
            await repo.ensure_indexes()
            recs = [rec(e, i) for i, e in enumerate(stream)]
            bounds = sorted({0, len(recs), *(c for c in cuts if c <= len(recs))})
            for lo, hi in itertools.pairwise(bounds):
                await repo.upsert_many(plan_batch(recs[lo:hi]).events)
            docs = await col.find({}, {"_id": 0}).to_list(None)
            assert len(docs) == len({d["id"] for d in docs}), "duplicate documents"
            return {d["id"]: (d["title"], d["parent_task_id"]) for d in docs}
        finally:
            client.close()

    stored = asyncio.run(run())

    assert stored == {e["id"]: (e["title"], e["parent_task_id"]) for e in stream}
