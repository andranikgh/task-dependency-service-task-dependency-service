"""Hypothesis through the real HTTP endpoint and MongoDB: random forests
(with cycles and missing ancestors), ingested shuffled and duplicated in
random batches, always give exactly the oracle's chain for every task."""

from __future__ import annotations

import asyncio
import itertools
import json
import os
import random

import pytest
import redis
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from app import mongo
from app.config import Settings
from app.events import Record, plan_batch
from app.models import Task
from tests.integration.conftest import app_client
from tests.unit.test_chain_properties import oracle

pytestmark = pytest.mark.integration

N = 15
node_ids = [f"h{i}" for i in range(N)]
graphs = st.dictionaries(
    st.sampled_from(node_ids),
    st.one_of(st.none(), st.none(), st.sampled_from([*node_ids, "ghost"])),
    min_size=1,
)


@settings(
    max_examples=25,
    deadline=None,
    suppress_health_check=[HealthCheck.too_slow, HealthCheck.function_scoped_fixture],
)
@given(parents=graphs, rnd=st.randoms(use_true_random=False), dup=st.integers(1, 3))
def test_endpoint_matches_oracle(
    service_env: None, parents: dict[str, str | None], rnd: random.Random, dup: int
) -> None:
    events = [{"id": t, "title": t.upper(), "parent_task_id": p} for t, p in parents.items()] * dup
    rnd.shuffle(events)
    records = [Record("t", 0, i, None, json.dumps(e).encode()) for i, e in enumerate(events)]
    cuts = sorted({0, len(records), *(rnd.randrange(len(records) + 1) for _ in range(3))})
    tasks = {t: Task(id=t, title=t.upper(), parent_task_id=p) for t, p in parents.items()}

    async def run() -> None:
        s = Settings(_env_file=None, mongodb_url=os.environ["MONGODB_URL"])
        client = mongo.create_client(s)
        repo = mongo.MongoTaskRepository(mongo.tasks_collection(client, s))
        try:
            # Data is written straight to Mongo (no ingest -> no invalidation),
            # so each example starts from an empty store *and* an empty cache.
            await mongo.tasks_collection(client, s).delete_many({})
            redis.Redis.from_url(os.environ["REDIS_URL"]).flushdb()
            for lo, hi in itertools.pairwise(cuts):
                await repo.upsert_many(plan_batch(records[lo:hi]).events)
            async with app_client(CHAIN_MAX_DEPTH="8", CHAIN_SEGMENT_SIZE="3") as api:
                for start in parents:
                    body = (await api.get(f"/tasks/{start}/dependency-chain")).json()
                    path, issue = oracle(tasks, start, 8)
                    assert [t["id"] for t in body["chain"]] == path, start
                    assert body["issue"] == issue, start
                    assert body["complete"] is (issue is None)
        finally:
            await client.close()

    asyncio.run(run())
