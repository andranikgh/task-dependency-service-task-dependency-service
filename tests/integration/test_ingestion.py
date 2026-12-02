from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Sequence
from typing import Any

import pytest
from aiokafka import AIOKafkaConsumer
from httpx import ASGITransport, AsyncClient

from app import mongo
from app.config import Settings
from app.events import TaskEvent
from app.mongo import MongoTaskRepository
from scripts.produce_events import random_tree
from tests.integration.helpers import (
    committed_offsets,
    create_topics,
    eventually,
    ingest_settings,
    produce,
    running_consumer,
    uid,
)

pytestmark = pytest.mark.integration


@pytest.fixture
async def topic(kafka_bootstrap: str) -> str:
    name = uid("tasks")
    await create_topics(kafka_bootstrap, name, f"{name}.dlq")
    return name


@pytest.fixture
async def repo(mongo_url: str, mongo_db: Any) -> AsyncIterator[MongoTaskRepository]:
    s = Settings(_env_file=None, mongodb_url=mongo_url)
    client = mongo.create_client(s)
    r = MongoTaskRepository(mongo.tasks_collection(client, s))
    await r.ensure_indexes()
    yield r
    await client.close()


async def count(mongo_db: Any, **flt: Any) -> int:
    n: int = await mongo_db["tasks"].count_documents(flt)
    return n


async def test_event_from_stream_is_readable_via_get_task(
    service_env: None,
    mongo_db: Any,
    kafka_bootstrap: str,
    topic: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An ingested task can be read back, end to end through the real app
    and its in-process consumer."""
    monkeypatch.setenv("INGEST_ENABLED", "true")
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", kafka_bootstrap)
    monkeypatch.setenv("KAFKA_TOPIC", topic)
    monkeypatch.setenv("KAFKA_DLQ_TOPIC", f"{topic}.dlq")
    monkeypatch.setenv("KAFKA_GROUP_ID", uid("group"))
    from app.main import app

    async with (
        app.router.lifespan_context(app),
        AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as api,
    ):
        await produce(kafka_bootstrap, topic, [{"id": "e1", "title": "From stream"}])

        async def readable() -> bool:
            return (await api.get("/tasks/e1")).status_code == 200

        await eventually(readable)
        resp = await api.get("/tasks/e1")
    assert resp.json() == {"id": "e1", "title": "From stream", "parent_task_id": None}


async def test_same_event_five_times_yields_one_unchanged_document(
    repo: MongoTaskRepository, mongo_db: Any, mongo_url: str, kafka_bootstrap: str, topic: str
) -> None:
    settings = ingest_settings(mongo_url, kafka_bootstrap, topic)
    event = {"id": "dup", "title": "Once", "parent_task_id": "p"}
    await produce(kafka_bootstrap, topic, [event] * 5)

    async with running_consumer(settings, repo):

        async def all_five_consumed() -> bool:
            offsets = await committed_offsets(kafka_bootstrap, settings.kafka_group_id)
            return sum(offsets.values()) == 5

        await eventually(all_five_consumed)

    assert await count(mongo_db, id="dup") == 1
    doc = await mongo_db["tasks"].find_one({"id": "dup"}, {"_id": 0})
    assert doc == event


async def _count_is(mongo_db: Any, n: int, **flt: Any) -> bool:
    return await count(mongo_db, **flt) == n


async def test_shuffled_tree_arrives_completely(
    repo: MongoTaskRepository, mongo_db: Any, mongo_url: str, kafka_bootstrap: str, topic: str
) -> None:
    events = random_tree("rt", 300, depth=8, seed=7)  # shuffled: children before parents
    await produce(kafka_bootstrap, topic, events)

    async with running_consumer(ingest_settings(mongo_url, kafka_bootstrap, topic), repo):
        await eventually(lambda: _count_is(mongo_db, 300))

    stored = {
        d["id"]: d["parent_task_id"]
        async for d in mongo_db["tasks"].find({}, {"_id": 0, "id": 1, "parent_task_id": 1})
    }
    assert stored == {e["id"]: e["parent_task_id"] for e in events}


async def test_poison_message_goes_to_dlq_and_consumer_keeps_going(
    repo: MongoTaskRepository, mongo_db: Any, mongo_url: str, kafka_bootstrap: str, topic: str
) -> None:
    await produce(
        kafka_bootstrap,
        topic,
        [{"id": "before", "title": "ok"}, b"{not json", {"id": "after", "title": "ok"}],
    )

    async with running_consumer(ingest_settings(mongo_url, kafka_bootstrap, topic), repo):
        await eventually(lambda: _count_is(mongo_db, 2))

    dlq = AIOKafkaConsumer(
        f"{topic}.dlq", bootstrap_servers=kafka_bootstrap, auto_offset_reset="earliest"
    )
    await dlq.start()
    try:
        msg = await asyncio.wait_for(dlq.getone(), timeout=15)
    finally:
        await dlq.stop()
    headers = {k: v.decode() for k, v in msg.headers}
    assert msg.value == b"{not json"
    assert headers["x-source-topic"] == topic
    assert "x-error" in headers
    assert headers["x-source-offset"].isdigit()


async def test_consumer_restart_resumes_without_loss_or_duplicates(
    repo: MongoTaskRepository, mongo_db: Any, mongo_url: str, kafka_bootstrap: str, topic: str
) -> None:
    settings = ingest_settings(mongo_url, kafka_bootstrap, topic)
    first = [{"id": f"r{i}", "title": "first"} for i in range(50)]
    second = [{"id": f"r{i}", "title": "second"} for i in range(25, 75)]

    await produce(kafka_bootstrap, topic, first)
    async with running_consumer(settings, repo):
        await eventually(lambda: _count_is(mongo_db, 50))
    # Produced while no consumer is running; a new consumer in the same group resumes.
    await produce(kafka_bootstrap, topic, second)
    async with running_consumer(settings, repo):
        await eventually(lambda: _count_is(mongo_db, 50, title="second"))

        async def all_committed() -> bool:
            offsets = await committed_offsets(kafka_bootstrap, settings.kafka_group_id)
            return sum(offsets.values()) == 100

        await eventually(all_committed)

    assert await count(mongo_db) == 75
    assert await count(mongo_db, title="first") == 25


class _BreakableRepo(MongoTaskRepository):
    def __init__(self, inner: MongoTaskRepository) -> None:
        self.__dict__.update(inner.__dict__)
        self.broken = True
        self.attempts = 0

    async def upsert_many(self, events: Sequence[TaskEvent]) -> None:
        self.attempts += 1
        if self.broken:
            from pymongo.errors import AutoReconnect

            raise AutoReconnect("injected: mongo unreachable")
        await super().upsert_many(events)


async def test_transient_mongo_failure_is_retried_and_never_committed_early(
    repo: MongoTaskRepository, mongo_db: Any, mongo_url: str, kafka_bootstrap: str, topic: str
) -> None:
    settings = ingest_settings(mongo_url, kafka_bootstrap, topic, ingest_write_attempts=2)
    breakable = _BreakableRepo(repo)
    await produce(kafka_bootstrap, topic, [{"id": "t", "title": "survives outage"}])

    async with running_consumer(settings, breakable):
        await eventually(lambda: breakable.attempts >= 4)  # >= 2 full retry rounds
        assert await committed_offsets(kafka_bootstrap, settings.kafka_group_id) == {}
        assert await count(mongo_db, id="t") == 0

        breakable.broken = False
        await eventually(lambda: _count_is(mongo_db, 1, id="t"))

        async def committed() -> bool:
            return (
                sum((await committed_offsets(kafka_bootstrap, settings.kafka_group_id)).values())
                == 1
            )

        await eventually(committed)


async def test_concurrent_upserts_of_the_same_new_id_never_duplicate(
    repo: MongoTaskRepository, mongo_db: Any
) -> None:
    for round_ in range(20):
        tid = f"race-{round_}"
        events = [TaskEvent(id=tid, title=f"w{i}") for i in range(25)]
        await asyncio.gather(*(repo.upsert_many([e]) for e in events))
        assert await count(mongo_db, id=tid) == 1


async def _doc(mongo_db: Any, tid: str) -> dict[str, Any]:
    doc: dict[str, Any] = await mongo_db["tasks"].find_one({"id": tid}, {"_id": 0})
    return doc


async def test_versioned_replay_of_an_older_event_never_reverts_a_newer_one(
    repo: MongoTaskRepository, mongo_db: Any
) -> None:
    await repo.upsert_many([TaskEvent(id="v", title="new", parent_task_id="p2", version=2)])
    await repo.upsert_many([TaskEvent(id="v", title="old", parent_task_id="p1", version=1)])
    await repo.upsert_many([TaskEvent(id="v", title="same version", version=2)])

    assert await _doc(mongo_db, "v") == {
        "id": "v",
        "title": "new",
        "parent_task_id": "p2",
        "version": 2,
    }
    assert await count(mongo_db, id="v") == 1


async def test_unversioned_events_keep_last_write_wins(
    repo: MongoTaskRepository, mongo_db: Any
) -> None:
    await repo.upsert_many([TaskEvent(id="u", title="versioned", version=5)])
    await repo.upsert_many([TaskEvent(id="u", title="unversioned")])

    assert (await _doc(mongo_db, "u"))["title"] == "unversioned"


async def test_concurrent_versions_of_a_new_id_converge_to_the_highest(
    repo: MongoTaskRepository, mongo_db: Any
) -> None:
    """The insert race on a brand-new id: losers get E11000 and are re-checked
    as plain updates, so the highest version wins whatever the interleaving."""
    for round_ in range(10):
        tid = f"vr-{round_}"
        events = [TaskEvent(id=tid, title=f"v{v}", version=v) for v in range(25)]
        await asyncio.gather(*(repo.upsert_many([e]) for e in reversed(events)))

        doc = await _doc(mongo_db, tid)
        assert (doc["title"], doc["version"]) == ("v24", 24)
        assert await count(mongo_db, id=tid) == 1
