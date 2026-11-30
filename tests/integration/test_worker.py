"""The standalone worker and the producer CLI, run as real processes."""

from __future__ import annotations

import asyncio
import json
import os
import signal
import subprocess
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

import pytest
from aiokafka import AIOKafkaConsumer

from tests.integration.helpers import committed_offsets, create_topics, eventually, produce, uid

pytestmark = pytest.mark.integration


async def run(cmd: list[str], **kw: Any) -> subprocess.CompletedProcess[str]:
    def call() -> subprocess.CompletedProcess[str]:
        return subprocess.run(cmd, text=True, **kw)

    return await asyncio.to_thread(call)


@contextmanager
def worker(env: dict[str, str]) -> Iterator[subprocess.Popen[bytes]]:
    proc = subprocess.Popen(
        [sys.executable, "-m", "app.worker"],
        env=os.environ | env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    )
    try:
        yield proc
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(10)
        if proc.stdout is not None:
            proc.stdout.close()


@pytest.fixture
async def worker_env(service_env: None, mongo_db: Any, kafka_bootstrap: str) -> dict[str, str]:
    topic = uid("wrk")
    await create_topics(kafka_bootstrap, topic, f"{topic}.dlq", partitions=6)
    return {
        "KAFKA_BOOTSTRAP_SERVERS": kafka_bootstrap,
        "KAFKA_TOPIC": topic,
        "KAFKA_DLQ_TOPIC": f"{topic}.dlq",
        "KAFKA_GROUP_ID": uid("group"),
        "KAFKA_METADATA_MAX_AGE_MS": "1000",
        "INGEST_POLL_TIMEOUT_MS": "200",
        "INGEST_BATCH_MAX_RECORDS": "200",
        "LOG_LEVEL": "INFO",
    }


async def test_worker_ingests_and_exits_cleanly_on_sigterm(
    worker_env: dict[str, str], mongo_db: Any, kafka_bootstrap: str
) -> None:
    events = [{"id": f"w{i}", "title": "T"} for i in range(50)]
    with worker(worker_env) as proc:
        await produce(kafka_bootstrap, worker_env["KAFKA_TOPIC"], events)

        async def all_in() -> bool:
            return int(await mongo_db["tasks"].count_documents({})) == 50

        await eventually(all_in, within_s=60)
        started = time.monotonic()
        proc.send_signal(signal.SIGTERM)
        code = await asyncio.to_thread(proc.wait, 30)
        took = time.monotonic() - started
        output = proc.stdout.read().decode() if proc.stdout else ""

    assert code == 0, output[-2000:]
    assert took < 10, took  # within Docker's default stop grace period
    assert "worker exited" in output
    assert "consumer stopped" in output


async def test_worker_killed_mid_stream_loses_nothing_and_duplicates_nothing(
    worker_env: dict[str, str], mongo_db: Any, kafka_bootstrap: str
) -> None:
    """kill -9 in the middle of ingestion, then restart: at-least-once
    redelivery plus idempotent upserts must give exactly the expected state."""
    n_ids, total = 4000, 8000  # every id appears twice: replays across the crash
    events = [{"id": f"k{i % n_ids}", "title": f"v{i // n_ids}"} for i in range(total)]
    topic = worker_env["KAFKA_TOPIC"]
    await produce(kafka_bootstrap, topic, events)

    with worker(worker_env) as first:

        async def some_progress() -> bool:
            return int(await mongo_db["tasks"].count_documents({})) >= 500

        await eventually(some_progress, within_s=60, interval=0.01)
        first.send_signal(signal.SIGKILL)
        await asyncio.to_thread(first.wait, 10)
    partial = int(await mongo_db["tasks"].count_documents({}))
    committed_at_crash = sum(
        (await committed_offsets(kafka_bootstrap, worker_env["KAFKA_GROUP_ID"])).values()
    )
    assert committed_at_crash < total, "crash came too late to prove anything"

    with worker(worker_env):

        async def all_committed() -> bool:
            offsets = await committed_offsets(kafka_bootstrap, worker_env["KAFKA_GROUP_ID"])
            return sum(offsets.values()) == total

        await eventually(all_committed, within_s=120)

    docs = await mongo_db["tasks"].count_documents({})
    dupes = await (
        await mongo_db["tasks"].aggregate(
            [{"$group": {"_id": "$id", "n": {"$sum": 1}}}, {"$match": {"n": {"$gt": 1}}}]
        )
    ).to_list(None)
    stale = await mongo_db["tasks"].count_documents({"title": {"$ne": "v1"}})
    assert partial < n_ids or committed_at_crash < total
    assert docs == n_ids
    assert dupes == []
    assert stale == 0  # last event per id wins (v1 was produced after v0 for each id)


async def test_producer_cli_dry_run_and_real_send(kafka_bootstrap: str) -> None:
    topic = uid("cli")
    await create_topics(kafka_bootstrap, topic, partitions=1)
    cmd = [
        sys.executable,
        "-m",
        "scripts.produce_events",
        "--bootstrap",
        kafka_bootstrap,
        "--topic",
        topic,
    ]

    dry = await run(
        [*cmd, "--dry-run", "scenario", "out-of-order", "--n", "4", "--prefix", "cli"],
        capture_output=True,
        check=True,
    )
    printed = [json.loads(line) for line in dry.stdout.splitlines()]
    assert printed[0]["id"] == "cli-3"  # the child is sent before its parents
    assert sorted(e["id"] for e in printed) == ["cli-0", "cli-1", "cli-2", "cli-3"]

    await run(
        [*cmd, "scenario", "replay", "--n", "2", "--times", "3", "--prefix", "r"],
        check=True,
        capture_output=True,
    )
    await run([*cmd, "raw", "not json"], check=True, capture_output=True)

    consumer = AIOKafkaConsumer(
        topic, bootstrap_servers=kafka_bootstrap, auto_offset_reset="earliest"
    )
    await consumer.start()
    try:
        got = await consumer.getmany(timeout_ms=10_000, max_records=100)
    finally:
        await consumer.stop()
    records = [r for recs in got.values() for r in recs]
    assert len(records) == 7
    assert records[0].key == b"r-0"  # keyed by task id
    assert records[-1].value == b"not json"
