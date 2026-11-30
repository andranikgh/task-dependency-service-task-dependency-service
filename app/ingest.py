"""Kafka -> MongoDB ingestion.

Delivery semantics: auto-commit is off, and offsets are committed only after
the batch has been written (valid events) and dead-lettered (poison). That
gives at-least-once delivery; idempotent upserts make redelivery harmless, so
the effect is exactly-once state.
"""

from __future__ import annotations

import asyncio
import contextlib
import enum
import functools
import logging
from collections.abc import Awaitable, Callable, Sequence

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, ConsumerRebalanceListener
from aiokafka.structs import ConsumerRecord, TopicPartition

from app.config import Settings
from app.events import Poison, Record, plan_batch
from app.ports import DeadLetterSink, TaskRepository
from app.retry import backoff_delay, retry

log = logging.getLogger(__name__)

OnWritten = Callable[[Sequence[str]], Awaitable[None]]


class BatchProcessor:
    """Writes one polled batch. Raises if the batch could not be fully
    handled after bounded retries; the caller must then NOT commit."""

    def __init__(
        self,
        repo: TaskRepository,
        dlq: DeadLetterSink,
        *,
        attempts: int = 5,
        base_s: float = 0.2,
        max_s: float = 5.0,
        on_written: OnWritten | None = None,
    ) -> None:
        self._repo = repo
        self._dlq = dlq
        self._attempts = attempts
        self._base_s = base_s
        self._max_s = max_s
        self._on_written = on_written

    async def process(self, records: Sequence[Record]) -> None:
        batch = plan_batch(records)
        for p in batch.poison:
            ctx = _ctx(p.record)
            log.warning("poison message -> DLQ", extra={**ctx, "error": p.error})
            await retry(
                functools.partial(self._dlq.send, p),
                attempts=self._attempts,
                base_s=self._base_s,
                max_s=self._max_s,
                what="dead-letter send",
                context=ctx,
            )
        if batch.events:
            await retry(
                lambda: self._repo.upsert_many(batch.events),
                attempts=self._attempts,
                base_s=self._base_s,
                max_s=self._max_s,
                what="task upsert",
                context={"events": len(batch.events)},
            )
            if self._on_written is not None:
                ids = [e.id for e in batch.events]
                try:
                    await self._on_written(ids)
                except Exception:  # best effort (cache invalidation); never blocks ingest
                    log.warning("post-write hook failed", exc_info=True)
        log.info(
            "batch ingested",
            extra={
                "records": len(records),
                "upserted": len(batch.events),
                "dlq": len(batch.poison),
            },
        )


def _ctx(r: Record) -> dict[str, object]:
    return {"topic": r.topic, "partition": r.partition, "offset": r.offset}


class KafkaDeadLetterSink:
    def __init__(self, producer: AIOKafkaProducer, topic: str) -> None:
        self._producer = producer
        self._topic = topic

    async def send(self, poison: Poison) -> None:
        r = poison.record
        await self._producer.send_and_wait(
            self._topic,
            value=r.value,
            key=r.key,
            headers=[
                ("x-error", poison.error.encode()),
                ("x-source-topic", r.topic.encode()),
                ("x-source-partition", str(r.partition).encode()),
                ("x-source-offset", str(r.offset).encode()),
            ],
        )


class ConsumerState(enum.StrEnum):
    DISABLED = "disabled"
    CONNECTING = "connecting"
    RUNNING = "running"
    STOPPED = "stopped"


class _WaitForInFlightBatch(ConsumerRebalanceListener):  # type: ignore[misc]
    """On revocation, wait until the in-flight batch is written and committed,
    so another member never re-processes it concurrently."""

    def __init__(self, lock: asyncio.Lock) -> None:
        self._lock = lock

    async def on_partitions_revoked(self, revoked: list[TopicPartition]) -> None:
        async with self._lock:
            log.info("partitions revoked", extra={"partitions": [str(tp) for tp in revoked]})

    async def on_partitions_assigned(self, assigned: list[TopicPartition]) -> None:
        log.info("partitions assigned", extra={"partitions": [str(tp) for tp in assigned]})


ProcessorFactory = Callable[[DeadLetterSink], BatchProcessor]


class TaskEventConsumer:
    """Long-running consume loop. Survives Kafka being down (at start-up or
    mid-run) and never commits a batch that was not fully handled."""

    def __init__(self, settings: Settings, make_processor: ProcessorFactory) -> None:
        self._s = settings
        self._make_processor = make_processor
        self._stopping = asyncio.Event()
        self._batch_lock = asyncio.Lock()
        self.state = ConsumerState.CONNECTING

    def stop(self) -> None:
        self._stopping.set()

    async def run(self) -> None:
        attempt = 0
        while not self._stopping.is_set():
            consumer, producer = self._build_clients()
            try:
                self.state = ConsumerState.CONNECTING
                await producer.start()
                await consumer.start()
                consumer.subscribe(
                    [self._s.kafka_topic], listener=_WaitForInFlightBatch(self._batch_lock)
                )
                attempt = 0
                self.state = ConsumerState.RUNNING
                log.info(
                    "consumer running",
                    extra={"topic": self._s.kafka_topic, "group": self._s.kafka_group_id},
                )
                processor = self._make_processor(
                    KafkaDeadLetterSink(producer, self._s.kafka_dlq_topic)
                )
                await self._poll_loop(consumer, processor)
            except asyncio.CancelledError:
                raise
            except Exception:
                attempt += 1
                delay = backoff_delay(min(attempt, 6), 0.5, 10.0)
                log.warning(
                    "kafka unavailable, reconnecting",
                    exc_info=True,
                    extra={"retry_in_s": round(delay, 2)},
                )
                await self._sleep_unless_stopping(delay)
            finally:
                await _quietly(consumer.stop())
                await _quietly(producer.stop())
        self.state = ConsumerState.STOPPED
        log.info("consumer stopped")

    def _build_clients(self) -> tuple[AIOKafkaConsumer, AIOKafkaProducer]:
        common = {
            "bootstrap_servers": self._s.kafka_bootstrap_servers,
            "metadata_max_age_ms": self._s.kafka_metadata_max_age_ms,
        }
        consumer = AIOKafkaConsumer(
            group_id=self._s.kafka_group_id,
            enable_auto_commit=False,
            auto_offset_reset="earliest",  # a new group must not skip already-produced events
            max_poll_records=self._s.ingest_batch_max_records,
            **common,
        )
        producer = AIOKafkaProducer(acks="all", enable_idempotence=True, **common)
        return consumer, producer

    async def _poll_loop(self, consumer: AIOKafkaConsumer, processor: BatchProcessor) -> None:
        while not self._stopping.is_set():
            polled: dict[TopicPartition, list[ConsumerRecord]] = await consumer.getmany(
                timeout_ms=self._s.ingest_poll_timeout_ms,
                max_records=self._s.ingest_batch_max_records,
            )
            if not polled:
                continue
            async with self._batch_lock:
                records = [_to_record(r) for recs in polled.values() for r in recs]
                try:
                    await processor.process(records)
                except Exception:
                    # Retries exhausted: do not commit; rewind so the same batch is
                    # polled again. The consumer stalls rather than losing data.
                    for tp, recs in polled.items():
                        consumer.seek(tp, recs[0].offset)
                    log.error(
                        "batch failed after retries; rewinding, not committing",
                        exc_info=True,
                        extra={
                            "positions": {str(tp): recs[0].offset for tp, recs in polled.items()}
                        },
                    )
                    await self._sleep_unless_stopping(self._s.ingest_retry_max_s)
                    continue
                offsets = {tp: recs[-1].offset + 1 for tp, recs in polled.items()}
                await consumer.commit(offsets)
                log.debug("committed", extra={"offsets": {str(tp): o for tp, o in offsets.items()}})

    async def _sleep_unless_stopping(self, seconds: float) -> None:
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(self._stopping.wait(), timeout=seconds)


def _to_record(r: ConsumerRecord) -> Record:
    return Record(topic=r.topic, partition=r.partition, offset=r.offset, key=r.key, value=r.value)


async def _quietly(aw: Awaitable[object]) -> None:
    try:
        await aw
    except Exception:
        log.debug("error while closing kafka client", exc_info=True)


def build_consumer(
    settings: Settings, repo: TaskRepository, on_written: OnWritten | None = None
) -> TaskEventConsumer:
    def make_processor(dlq: DeadLetterSink) -> BatchProcessor:
        return BatchProcessor(
            repo,
            dlq,
            attempts=settings.ingest_write_attempts,
            base_s=settings.ingest_retry_base_s,
            max_s=settings.ingest_retry_max_s,
            on_written=on_written,
        )

    return TaskEventConsumer(settings, make_processor)


async def ensure_indexes_with_retry(repo: TaskRepository) -> None:
    """Retry until the indexes exist. Mongo being down only delays this; it
    never crashes the process."""
    attempt = 0
    while True:
        try:
            await repo.ensure_indexes()
            return
        except Exception:
            attempt += 1
            delay = backoff_delay(min(attempt, 6), 0.5, 10.0)
            log.warning("cannot ensure indexes yet", extra={"retry_in_s": round(delay, 2)})
            await asyncio.sleep(delay)


async def run_ingestion(consumer: TaskEventConsumer, repo: TaskRepository) -> None:
    """Consume only once the unique index exists, so concurrent upserts can
    never duplicate a task."""
    await ensure_indexes_with_retry(repo)
    await consumer.run()


async def stop_ingestion(
    consumer: TaskEventConsumer, task: asyncio.Task[None], timeout_s: float = 15.0
) -> None:
    """Graceful: let the in-flight batch finish and commit, then leave the group."""
    consumer.stop()
    try:
        await asyncio.wait_for(asyncio.shield(task), timeout=timeout_s)
    except TimeoutError:
        log.warning("ingestion did not stop in time; cancelling")
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
