from __future__ import annotations

import asyncio
import inspect
import json
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from contextlib import asynccontextmanager
from typing import Any

from aiokafka import AIOKafkaProducer
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from aiokafka.structs import TopicPartition

from app.config import Settings
from app.ingest import TaskEventConsumer, build_consumer, run_ingestion, stop_ingestion
from app.ports import TaskRepository


def uid(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:8]}"


async def create_topics(bootstrap: str, *names: str, partitions: int = 3) -> None:
    admin = AIOKafkaAdminClient(bootstrap_servers=bootstrap)
    await admin.start()
    try:
        await admin.create_topics(
            [NewTopic(n, num_partitions=partitions, replication_factor=1) for n in names]
        )
    finally:
        await admin.close()


async def committed_offsets(bootstrap: str, group: str) -> dict[TopicPartition, int]:
    admin = AIOKafkaAdminClient(bootstrap_servers=bootstrap)
    await admin.start()
    try:
        raw = await admin.list_consumer_group_offsets(group)
        return {tp: meta.offset for tp, meta in raw.items() if meta.offset >= 0}
    finally:
        await admin.close()


async def produce(bootstrap: str, topic: str, events: Sequence[dict[str, Any] | bytes]) -> None:
    producer = AIOKafkaProducer(bootstrap_servers=bootstrap, acks="all")
    await producer.start()
    try:
        for e in events:
            if isinstance(e, bytes):
                await producer.send(topic, value=e)
            else:
                await producer.send(topic, value=json.dumps(e).encode(), key=str(e["id"]).encode())
        await producer.flush()
    finally:
        await producer.stop()


async def eventually(
    check: Callable[[], bool | Awaitable[bool]], within_s: float = 30.0, interval: float = 0.1
) -> None:
    deadline = asyncio.get_running_loop().time() + within_s
    while True:
        result = check()
        if await result if inspect.isawaitable(result) else result:
            return
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError(f"condition not met within {within_s}s")
        await asyncio.sleep(interval)


def ingest_settings(mongo_url: str, bootstrap: str, topic: str, **kw: Any) -> Settings:
    base: dict[str, Any] = {
        "mongodb_url": mongo_url,
        "kafka_bootstrap_servers": bootstrap,
        "kafka_topic": topic,
        "kafka_dlq_topic": f"{topic}.dlq",
        "kafka_group_id": uid("group"),
        "ingest_poll_timeout_ms": 200,
        "ingest_retry_base_s": 0.05,
        "ingest_retry_max_s": 0.2,
        "kafka_metadata_max_age_ms": 1000,
    }
    return Settings(_env_file=None, **(base | kw))


@asynccontextmanager
async def running_consumer(
    settings: Settings, repo: TaskRepository
) -> AsyncIterator[TaskEventConsumer]:
    consumer = build_consumer(settings, repo)
    task = asyncio.create_task(run_ingestion(consumer, repo))
    try:
        yield consumer
    finally:
        await stop_ingestion(consumer, task)
