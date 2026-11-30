"""Consumer lifecycle and failure handling, with a fake aiokafka consumer."""

from __future__ import annotations

import asyncio
import json
from typing import Any

import pytest
from aiokafka.errors import CommitFailedError, MessageSizeTooLargeError
from aiokafka.structs import ConsumerRecord, TopicPartition

from app.config import Settings
from app.errors import IndexBuildBlocked, UndeliverableDeadLetter
from app.events import Poison, Record
from app.ingest import (
    BatchProcessor,
    KafkaDeadLetterSink,
    TaskEventConsumer,
    ensure_indexes_with_retry,
    run_ingestion,
    stop_ingestion,
    watch_ingestion,
)
from tests.fakes import FlakyRepo, InMemoryRepo, ListDLQ, wait_until

TP = TopicPartition("tasks.events", 0)


def crec(offset: int, value: object) -> ConsumerRecord:
    body = value if isinstance(value, bytes) else json.dumps(value).encode()
    return ConsumerRecord(
        topic=TP.topic,
        partition=TP.partition,
        offset=offset,
        timestamp=0,
        timestamp_type=0,
        key=None,
        value=body,
        checksum=None,
        serialized_key_size=0,
        serialized_value_size=len(body),
        headers=[],
    )


class FakeKafka:
    """Serves queued batches, records seeks and commits."""

    def __init__(self, batches: list[dict[TopicPartition, list[ConsumerRecord]]]) -> None:
        self.batches = batches
        self.seeks: list[tuple[TopicPartition, int]] = []
        self.commits: list[dict[TopicPartition, int]] = []
        self.commit_error: Exception | None = None

    async def getmany(self, *, timeout_ms: int, max_records: int) -> Any:
        await asyncio.sleep(0)
        return self.batches.pop(0) if self.batches else {}

    def seek(self, tp: TopicPartition, offset: int) -> None:
        self.seeks.append((tp, offset))

    async def commit(self, offsets: dict[TopicPartition, int]) -> None:
        if self.commit_error is not None:
            err, self.commit_error = self.commit_error, None
            raise err
        self.commits.append(offsets)


def settings(**kw: Any) -> Settings:
    base: dict[str, Any] = {"ingest_retry_max_s": 0.01, "ingest_poll_timeout_ms": 1}
    return Settings(_env_file=None, **(base | kw))


def make(
    repo: InMemoryRepo, dlq: ListDLQ | None = None
) -> tuple[TaskEventConsumer, BatchProcessor]:
    proc = BatchProcessor(repo, dlq or ListDLQ(), attempts=2, base_s=0, max_s=0)
    return TaskEventConsumer(settings(), lambda _: proc), proc


async def drive(
    consumer: TaskEventConsumer, kafka: FakeKafka, proc: BatchProcessor, until: Any
) -> None:
    async def stopper() -> None:
        await wait_until(until)
        consumer.stop()

    await asyncio.wait_for(
        asyncio.gather(consumer._poll_loop(kafka, proc), stopper()),
        timeout=5,
    )


async def test_commits_next_offset_only_after_the_write() -> None:
    repo = InMemoryRepo()
    consumer, proc = make(repo)
    kafka = FakeKafka(
        [{TP: [crec(7, {"id": "a", "title": "A"}), crec(8, {"id": "b", "title": "B"})]}]
    )

    await drive(consumer, kafka, proc, until=lambda: kafka.commits)

    assert kafka.commits == [{TP: 9}]
    assert set(repo.tasks) == {"a", "b"}
    assert consumer.status()["state"] == "running"
    assert consumer.status()["seconds_since_last_commit"] is not None


async def test_failed_batch_is_rewound_not_committed_and_reported_as_stalled() -> None:
    repo = FlakyRepo(failures=2)  # both attempts of the first round fail
    consumer, proc = make(repo)
    batch = {TP: [crec(3, {"id": "a", "title": "A"})]}
    kafka = FakeKafka([batch])

    await drive(consumer, kafka, proc, until=lambda: kafka.seeks)

    assert kafka.seeks == [(TP, 3)]
    assert kafka.commits == []
    assert consumer.status()["state"] == "stalled"
    assert "mongo blip" in (consumer.last_error or "")

    # Redelivered after the rewind: now it succeeds and the stall clears.
    kafka.batches.append(batch)
    consumer.stopping.clear()
    await drive(consumer, kafka, proc, until=lambda: kafka.commits)
    assert kafka.commits == [{TP: 4}]
    assert consumer.status()["state"] == "running"
    assert consumer.last_error is None


async def test_commit_lost_to_rebalance_keeps_consuming() -> None:
    repo = InMemoryRepo()
    consumer, proc = make(repo)
    kafka = FakeKafka(
        [{TP: [crec(0, {"id": "a", "title": "A"})]}, {TP: [crec(1, {"id": "b", "title": "B"})]}]
    )
    kafka.commit_error = CommitFailedError("rebalanced")

    await drive(consumer, kafka, proc, until=lambda: kafka.commits)

    # The poll loop survived the failed commit and handled the next batch.
    assert kafka.commits == [{TP: 2}]
    assert set(repo.tasks) == {"a", "b"}


async def test_backoff_after_a_failed_batch_does_not_hold_the_rebalance_lock() -> None:
    repo = FlakyRepo(failures=100)
    consumer = TaskEventConsumer(
        settings(ingest_retry_max_s=5),
        lambda _: BatchProcessor(repo, ListDLQ(), attempts=1, base_s=0, max_s=0),
    )
    proc = BatchProcessor(repo, ListDLQ(), attempts=1, base_s=0, max_s=0)
    kafka = FakeKafka([{TP: [crec(0, {"id": "a", "title": "A"})]}])
    loop = asyncio.create_task(consumer._poll_loop(kafka, proc))
    await wait_until(lambda: bool(kafka.seeks))

    # A rebalance (revocation) must be able to take the lock during the back-off.
    await asyncio.wait_for(consumer._batch_lock.acquire(), timeout=0.5)
    consumer._batch_lock.release()
    consumer.stop()
    await asyncio.wait_for(loop, timeout=1)


async def test_valid_events_are_written_even_if_dead_lettering_fails() -> None:
    repo = InMemoryRepo()
    proc = BatchProcessor(repo, ListDLQ(failures=10), attempts=2, base_s=0, max_s=0)
    recs = [Record("t", 0, 0, None, b"garbage"), Record("t", 0, 1, None, b'{"id":"a","title":"A"}')]

    with pytest.raises(ConnectionError):
        await proc.process(recs)

    assert "a" in repo.tasks  # written; the batch is still not committed (raise)


async def test_undeliverable_poison_is_logged_and_does_not_stall(
    caplog: pytest.LogCaptureFixture,
) -> None:
    class Undeliverable(ListDLQ):
        calls = 0

        async def send(self, poison: Poison) -> None:
            Undeliverable.calls += 1
            raise UndeliverableDeadLetter("MessageSizeTooLargeError")

    repo = InMemoryRepo()
    proc = BatchProcessor(repo, Undeliverable(), attempts=5, base_s=0, max_s=0)

    await proc.process([Record("t", 2, 41, b"k", b"\x00 not json")])  # does not raise

    assert Undeliverable.calls == 1  # permanent: no retries
    rec = next(r for r in caplog.records if "could not be dead-lettered" in r.getMessage())
    assert rec.levelname == "ERROR"
    assert (rec.partition, rec.offset) == (2, 41)  # type: ignore[attr-defined]
    assert "not json" in rec.value_head  # type: ignore[attr-defined]


async def test_kafka_sink_maps_permanent_producer_errors() -> None:
    class Producer:
        async def send_and_wait(self, *a: object, **k: object) -> None:
            raise MessageSizeTooLargeError()

    sink = KafkaDeadLetterSink(Producer(), "dlq")

    with pytest.raises(UndeliverableDeadLetter):
        await sink.send(Poison(Record("t", 0, 0, None, b"x"), "bad"))


async def test_poison_messages_are_dead_lettered_concurrently() -> None:
    in_flight = 0
    peak = 0

    class SlowDLQ(ListDLQ):
        async def send(self, poison: Poison) -> None:
            nonlocal in_flight, peak
            in_flight += 1
            peak = max(peak, in_flight)
            await asyncio.sleep(0.01)
            in_flight -= 1
            self.sent.append(poison)

    dlq = SlowDLQ()
    await BatchProcessor(InMemoryRepo(), dlq, attempts=1).process(
        [Record("t", 0, i, None, b"bad") for i in range(5)]
    )

    assert len(dlq.sent) == 5
    assert peak == 5


# ------------------------------------------------------------------ index wait / lifecycle


class BlockedRepo(InMemoryRepo):
    def __init__(self, error: Exception, failures: int = 10**6) -> None:
        super().__init__()
        self.error = error
        self.failures = failures

    async def ensure_indexes(self) -> None:
        if self.failures > 0:
            self.failures -= 1
            raise self.error


async def test_blocked_index_is_reported_with_its_cause_and_shutdown_is_prompt(
    caplog: pytest.LogCaptureFixture,
) -> None:
    consumer, _ = make(InMemoryRepo())
    repo = BlockedRepo(IndexBuildBlocked('11000: E11000 duplicate key ... id: "t1"'))
    task = asyncio.create_task(run_ingestion(consumer, repo))
    await wait_until(lambda: consumer.last_error is not None)

    assert consumer.status()["state"] == "waiting_for_index"
    assert "duplicate key" in (consumer.last_error or "")
    blocked = next(r for r in caplog.records if "cannot be built" in r.getMessage())
    assert blocked.levelname == "ERROR"
    assert blocked.exc_info is not None

    started = asyncio.get_running_loop().time()
    await stop_ingestion(consumer, task, timeout_s=10)
    assert asyncio.get_running_loop().time() - started < 0.5  # not the full 10 s
    assert consumer.status()["state"] == "stopped"


async def test_index_wait_recovers_when_the_cause_is_fixed() -> None:
    repo = BlockedRepo(ConnectionError("mongo down"), failures=2)
    ready: list[bool] = []
    stop = asyncio.Event()

    ok = await asyncio.wait_for(
        ensure_indexes_with_retry(repo, stopping=stop, on_ready=lambda: ready.append(True)), 10
    )

    assert ok
    assert ready == [True]


async def test_crashed_ingestion_task_is_reported_and_shutdown_still_cleans_up() -> None:
    consumer, _ = make(InMemoryRepo())

    async def boom() -> None:
        raise ValueError("max_poll_records should be positive Integer")

    task = asyncio.create_task(boom())
    watch_ingestion(consumer, task)
    with pytest.raises(ValueError, match="positive"):
        await task
    await asyncio.sleep(0)

    assert consumer.status()["state"] == "failed"
    assert "positive" in (consumer.last_error or "")
    await stop_ingestion(consumer, task)  # must not raise


async def test_stop_ingestion_cancels_a_task_that_ignores_stop() -> None:
    consumer, _ = make(InMemoryRepo())
    task = asyncio.create_task(asyncio.sleep(3600))

    await stop_ingestion(consumer, task, timeout_s=0.05)

    assert task.cancelled()


async def test_consumer_construction_error_is_retried_not_fatal() -> None:
    """A bad client config is reported and retried (with back-off), and the
    state never claims to be running."""
    consumer = TaskEventConsumer(
        settings(kafka_bootstrap_servers="127.0.0.1:1"), lambda _: make(InMemoryRepo())[1]
    )
    task = asyncio.create_task(consumer.run())
    await wait_until(lambda: consumer.last_error is not None)

    assert consumer.status()["state"] == "connecting"
    consumer.stop()
    await asyncio.wait_for(task, 5)
    assert consumer.status()["state"] == "stopped"
