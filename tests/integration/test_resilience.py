"""Failure injection: every "degrades gracefully" claim has a test here.

Dependencies are *paused* (docker pause) to simulate the nastiest outage:
the TCP port still accepts connections but nothing ever answers, so only
timeouts protect us.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator, Iterator
from typing import Any

import pytest
from httpx import AsyncClient

from app import mongo
from app.config import Settings
from tests.containers import KafkaContainer, MongoContainer, RedisContainer, free_port
from tests.integration.conftest import app_client
from tests.integration.helpers import create_topics, eventually, produce, uid

pytestmark = pytest.mark.integration


async def seed(url: str, *pairs: tuple[str, str | None]) -> None:
    s = Settings(_env_file=None, mongodb_url=url)
    client = mongo.create_client(s)
    try:
        col = mongo.tasks_collection(client, s)
        await col.delete_many({})
        await col.insert_many(
            [{"id": i, "title": i.upper(), "parent_task_id": p} for i, p in pairs]
        )
    finally:
        await client.close()


CHAIN = [("root", None), ("mid", "root"), ("leaf", "mid"), ("other", "root")]


async def timed_get(api: AsyncClient, path: str) -> tuple[Any, float]:
    started = time.perf_counter()
    resp = await api.get(path)
    return resp, time.perf_counter() - started


# ------------------------------------------------------------------ Redis


@pytest.fixture
def own_redis() -> Iterator[RedisContainer]:
    with RedisContainer() as c:
        c.wait_ready()
        yield c


async def test_redis_paused_reads_stay_correct_fast_and_breaker_recovers(
    service_env: None, mongo_url: str, own_redis: RedisContainer
) -> None:
    await seed(mongo_url, *CHAIN)
    # The reset period (3 s) outlasts the paused loop below once the breaker
    # opens, so no half-open probe lands inside it (no wall-clock race).
    async with app_client(REDIS_URL=own_redis.url(), CACHE_BREAKER_RESET_S="3") as api:
        await api.get("/tasks/leaf/dependency-chain")  # warm the cache
        ready = (await api.get("/readyz")).json()
        assert ready["redis"] == "ok"
        assert ready["cache_stats"]["miss"] == 1

        own_redis.get_wrapped_container().pause()
        try:
            latencies = []
            for _ in range(15):
                resp, took = await timed_get(api, "/tasks/leaf/dependency-chain")
                assert resp.status_code == 200
                assert [t["id"] for t in resp.json()["chain"]] == ["mid", "root"]
                latencies.append(took)
            # Bounded by the cache timeout budget (2 x (0.1 + 0.1) s) per call...
            assert max(latencies) < 1.0, latencies
            # ...and once the breaker is open, Redis is skipped entirely.
            ready_resp = await api.get("/readyz")
            assert ready_resp.status_code == 200  # Redis is optional
            assert ready_resp.json()["redis"] == "down"
            assert ready_resp.json()["cache_circuit"] == "open"
            assert ready_resp.json()["cache_stats"]["skipped"] >= 5
            assert max(latencies[-5:]) < 0.25, latencies
        finally:
            own_redis.get_wrapped_container().unpause()

        async def cache_serves_again() -> bool:
            await api.get("/tasks/leaf/dependency-chain")
            stats = (await api.get("/readyz")).json()["cache_stats"]
            return int(stats.get("hit", 0)) > 0

        await eventually(cache_serves_again, within_s=15, interval=0.3)
        assert (await api.get("/readyz")).json()["cache_circuit"] == "closed"


async def test_redis_refusing_connections_is_harmless(service_env: None, mongo_url: str) -> None:
    await seed(mongo_url, *CHAIN)
    async with app_client(REDIS_URL=f"redis://127.0.0.1:{free_port()}") as api:
        resp, took = await timed_get(api, "/tasks/leaf/dependency-chain")

    assert resp.status_code == 200
    assert resp.json()["complete"] is True
    assert took < 1.0


# ------------------------------------------------------------------ MongoDB


@pytest.fixture
def own_mongo() -> Iterator[MongoContainer]:
    with MongoContainer() as c:
        c.wait_ready()
        yield c


async def test_mongo_down_gives_503_with_retry_after_not_500_or_hang(
    service_env: None, own_mongo: MongoContainer
) -> None:
    await seed(own_mongo.url(), *CHAIN)
    async with app_client(
        MONGODB_URL=own_mongo.url(),
        MONGO_TIMEOUT_MS="1000",
    ) as api:
        cached = await api.get("/tasks/leaf/dependency-chain")  # complete -> cached
        assert cached.status_code == 200

        own_mongo.get_wrapped_container().pause()
        try:
            for path in ("/tasks/other/dependency-chain", "/tasks/mid"):
                resp, took = await timed_get(api, path)
                assert resp.status_code == 503, path
                assert resp.headers["Retry-After"] == "5"
                assert resp.json() == {"detail": "Task store temporarily unavailable"}
                assert took < 1.5, (path, took)  # the 1 s operation cap, not a hang

            ready = await api.get("/readyz")
            assert ready.status_code == 503
            assert ready.json()["mongo"] == "down"

            # Graceful: a chain already in the cache is still served.
            still = await api.get("/tasks/leaf/dependency-chain")
            assert still.status_code == 200
            assert still.json() == cached.json()
        finally:
            own_mongo.get_wrapped_container().unpause()

        async def recovered() -> bool:
            return (await api.get("/tasks/other/dependency-chain")).status_code == 200

        await eventually(recovered, within_s=20, interval=0.3)


async def test_mongo_unreachable_at_startup_boots_and_answers_503(service_env: None) -> None:
    async with app_client(
        MONGODB_URL=f"mongodb://127.0.0.1:{free_port()}", MONGO_TIMEOUT_MS="500"
    ) as api:
        assert (await api.get("/healthz")).status_code == 200
        resp, took = await timed_get(api, "/tasks/x/dependency-chain")

    assert resp.status_code == 503
    assert took < 1.0, took


# ------------------------------------------------------------------ Kafka


@pytest.fixture
async def unstarted_kafka() -> AsyncIterator[KafkaContainer]:
    k = KafkaContainer()
    try:
        yield k
    finally:
        await asyncio.to_thread(k.stop)


async def test_kafka_down_at_startup_and_mid_run_reads_work_and_consumer_recovers(
    service_env: None, mongo_url: str, unstarted_kafka: KafkaContainer
) -> None:
    await seed(mongo_url, *CHAIN)
    topic = uid("res")
    env: dict[str, Any] = {
        "INGEST_ENABLED": "true",
        "KAFKA_BOOTSTRAP_SERVERS": unstarted_kafka.bootstrap(),
        "KAFKA_TOPIC": topic,
        "KAFKA_DLQ_TOPIC": f"{topic}.dlq",
        "KAFKA_GROUP_ID": uid("group"),
        "KAFKA_METADATA_MAX_AGE_MS": "1000",
        "INGEST_POLL_TIMEOUT_MS": "200",
    }
    async with app_client(**env) as api:
        # Kafka does not exist yet: the API is up and reads are unaffected.
        assert (await api.get("/tasks/leaf/dependency-chain")).json()["complete"] is True

        async def consumer_state() -> str:
            return str((await api.get("/readyz")).json()["kafka_consumer"]["state"])

        await eventually(lambda: _is(consumer_state(), "connecting"))
        status = (await api.get("/readyz")).json()["kafka_consumer"]
        assert status["last_error"]  # says *why* it is not running

        await asyncio.to_thread(unstarted_kafka.start)
        await asyncio.to_thread(unstarted_kafka.wait_ready)
        await create_topics(unstarted_kafka.bootstrap(), topic, f"{topic}.dlq")
        await produce(unstarted_kafka.bootstrap(), topic, [{"id": "late1", "title": "x"}])

        async def ingested(task_id: str) -> bool:
            return (await api.get(f"/tasks/{task_id}")).status_code == 200

        await eventually(lambda: ingested("late1"), within_s=60, interval=0.3)
        assert await consumer_state() == "running"

        # Mid-run outage: reads keep working while the broker is frozen.
        unstarted_kafka.get_wrapped_container().pause()
        try:
            await asyncio.sleep(2)  # the outage itself, not a wait for a condition
            assert (await api.get("/tasks/leaf/dependency-chain")).status_code == 200
            assert await consumer_state() != "failed"
        finally:
            unstarted_kafka.get_wrapped_container().unpause()
        await produce(unstarted_kafka.bootstrap(), topic, [{"id": "late2", "title": "y"}])
        await eventually(lambda: ingested("late2"), within_s=60, interval=0.3)


async def _is(value: Any, expected: str) -> bool:
    return bool(await value == expected)


# ------------------------------------------------------------------ staleness


async def test_late_ancestor_is_visible_immediately(
    service_env: None, mongo_url: str, mongo_db: Any
) -> None:
    await seed(mongo_url, ("leaf", "mid"))
    async with app_client() as api:
        early = (await api.get("/tasks/leaf/dependency-chain")).json()
        assert early["issue"] == "missing_ancestor"

        await mongo_db["tasks"].insert_many(
            [
                {"id": "mid", "title": "MID", "parent_task_id": "root"},
                {"id": "root", "title": "ROOT", "parent_task_id": None},
            ]
        )
        # No TTL wait: incomplete chains are never cached.
        late = (await api.get("/tasks/leaf/dependency-chain")).json()

    assert [t["id"] for t in late["chain"]] == ["mid", "root"]
    assert late["complete"] is True


async def test_reparenting_a_task_through_the_stream_invalidates_its_cached_chain(
    service_env: None, mongo_db: Any, kafka_bootstrap: str
) -> None:
    topic = uid("inv")
    await create_topics(kafka_bootstrap, topic, f"{topic}.dlq")
    async with app_client(
        INGEST_ENABLED="true",
        KAFKA_BOOTSTRAP_SERVERS=kafka_bootstrap,
        KAFKA_TOPIC=topic,
        KAFKA_DLQ_TOPIC=f"{topic}.dlq",
        KAFKA_GROUP_ID=uid("group"),
        INGEST_POLL_TIMEOUT_MS="200",
        CHAIN_CACHE_TTL_S="3600",  # only invalidation can make this pass
    ) as api:
        await produce(
            kafka_bootstrap,
            topic,
            [
                {"id": "a", "title": "A"},
                {"id": "b", "title": "B"},
                {"id": "x", "title": "X", "parent_task_id": "a"},
            ],
        )

        async def chain_is(expected: list[str]) -> bool:
            body = (await api.get("/tasks/x/dependency-chain")).json()
            return [t["id"] for t in body.get("chain", [])] == expected

        await eventually(lambda: chain_is(["a"]))  # now cached for an hour
        await produce(kafka_bootstrap, topic, [{"id": "x", "title": "X", "parent_task_id": "b"}])
        await eventually(lambda: chain_is(["b"]), within_s=10)


async def test_ancestor_change_reaches_cached_descendants_within_the_ttl_bound(
    service_env: None, mongo_url: str, mongo_db: Any
) -> None:
    ttl, jitter = 1.0, 0.1
    await seed(mongo_url, *CHAIN)
    async with app_client(CHAIN_CACHE_TTL_S=str(ttl), CHAIN_CACHE_TTL_JITTER=str(jitter)) as api:
        await api.get("/tasks/leaf/dependency-chain")  # cached
        await mongo_db["tasks"].update_one({"id": "root"}, {"$set": {"title": "RENAMED"}})
        changed_at = time.perf_counter()

        async def fresh() -> bool:
            body = (await api.get("/tasks/leaf/dependency-chain")).json()
            return bool(body["chain"][-1]["title"] == "RENAMED")

        await eventually(fresh, within_s=5, interval=0.05)
        staleness = time.perf_counter() - changed_at

    assert staleness <= ttl * (1 + jitter) + 0.2, staleness
