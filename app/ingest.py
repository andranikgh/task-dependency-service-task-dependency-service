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
import logging
import time
from collections.abc import Awaitable, Callable, Sequence
from typing import Any

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, ConsumerRebalanceListener
from aiokafka.errors import (
    CommitFailedError,
    IllegalStateError,
    MessageSizeTooLargeError,
    TopicAuthorizationFailedError,
)
from aiokafka.structs import ConsumerRecord, TopicPartition

from app.config import Settings
from app.errors import IndexBuildBlocked, UndeliverableDeadLetter
from app.events import Poison, Record, plan_batch
from app.ports import DeadLetterSink, TaskRepository
from app.retry import backoff_delay, retry

log = logging.getLogger(__name__)

OnWritten = Callable[[Sequence[str]], Awaitable[None]]

# How much of an undeliverable poison message is copied into the error log.
_LOGGED_VALUE_BYTES = 4096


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
        # Valid events first: a dead-letter problem must not hold back good data
        # (the batch is still not committed until the poison is handled too).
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
        if batch.poison:
            await asyncio.gather(*(self._dead_letter(p) for p in batch.poison))
        log.info(
            "batch ingested",
            extra={
                "records": len(records),
                "upserted": len(batch.events),
                "dlq": len(batch.poison),
            },
        )

    async def _dead_letter(self, p: Poison) -> None:
        ctx = _ctx(p.record)
        log.warning("poison message -> DLQ", extra={**ctx, "error": p.error})
        try:
            await retry(
                lambda: self._dlq.send(p),
                attempts=self._attempts,
                base_s=self._base_s,
                max_s=self._max_s,
                what="dead-letter send",
                context=ctx,
                give_up_on=(UndeliverableDeadLetter,),
            )
        except UndeliverableDeadLetter as exc:
            # Retrying cannot help, and stalling the partition forever would
            # block every later event. The record is preserved in the error log
            # (with its coordinates) instead -- loudly, never silently.
            value = p.record.value or b""
            log.error(
                "poison message could not be dead-lettered; logged here instead",
                extra={
                    **ctx,
                    "error": p.error,
                    "dlq_error": str(exc),
                    "value_bytes": len(value),
                    "value_head": value[:_LOGGED_VALUE_BYTES].decode(errors="replace"),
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
        try:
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
        except (MessageSizeTooLargeError, TopicAuthorizationFailedError) as exc:
            raise UndeliverableDeadLetter(type(exc).__name__) from exc


class ConsumerState(enum.StrEnum):
    DISABLED = "disabled"
    WAITING_FOR_INDEX = "waiting_for_index"  # Mongo down, or the index build is blocked
    CONNECTING = "connecting"  # (re)connecting to Kafka
    RUNNING = "running"
    STALLED = "stalled"  # a batch keeps failing; nothing is committed until it succeeds
    STOPPED = "stopped"
    FAILED = "failed"  # the ingestion task died; see logs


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
        self.stopping = asyncio.Event()
        self._batch_lock = asyncio.Lock()
        self.state = ConsumerState.CONNECTING
        self.last_error: str | None = None
        self._last_commit: float | None = None

    def stop(self) -> None:
        self.stopping.set()

    def status(self) -> dict[str, Any]:
        """What /readyz reports: enough to tell a stuck consumer at a glance."""
        return {
            "state": self.state.value,
            "last_error": self.last_error,
            "seconds_since_last_commit": (
                None
                if self._last_commit is None
                else round(time.monotonic() - self._last_commit, 1)
            ),
        }

    async def run(self) -> None:
        attempt = 0
        try:
            while not self.stopping.is_set():
                consumer: AIOKafkaConsumer | None = None
                producer: AIOKafkaProducer | None = None
                try:
                    self.state = ConsumerState.CONNECTING
                    consumer, producer = self._build_clients()
                    await producer.start()
                    await consumer.start()
                    consumer.subscribe(
                        [self._s.kafka_topic], listener=_WaitForInFlightBatch(self._batch_lock)
                    )
                    attempt = 0
                    self.state = ConsumerState.RUNNING
                    self.last_error = None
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
                except Exception as exc:
                    attempt += 1
                    delay = backoff_delay(min(attempt, 6), 0.5, 10.0)
                    self.last_error = repr(exc)
                    log.warning(
                        "kafka unavailable, reconnecting",
                        exc_info=True,
                        extra={"retry_in_s": round(delay, 2)},
                    )
                    await self.sleep_unless_stopping(delay)
                finally:
                    if consumer is not None:
                        await _quietly(consumer.stop())
                    if producer is not None:
                        await _quietly(producer.stop())
        finally:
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
        while not self.stopping.is_set():
            polled: dict[TopicPartition, list[ConsumerRecord]] = await consumer.getmany(
                timeout_ms=self._s.ingest_poll_timeout_ms,
                max_records=self._s.ingest_batch_max_records,
            )
            if not polled:
                continue
            if await self._handle(consumer, processor, polled):
                continue
            # The batch failed after all retries and was rewound. Back off
            # *outside* the batch lock, so a rebalance is not blocked meanwhile.
            await self.sleep_unless_stopping(self._s.ingest_retry_max_s)

    async def _handle(
        self,
        consumer: AIOKafkaConsumer,
        processor: BatchProcessor,
        polled: dict[TopicPartition, list[ConsumerRecord]],
    ) -> bool:
        """Process and commit one batch. False if it failed and was rewound."""
        async with self._batch_lock:
            records = [_to_record(r) for recs in polled.values() for r in recs]
            try:
                await processor.process(records)
            except Exception as exc:
                # Do not commit; rewind so the same batch is polled again. The
                # consumer stalls rather than losing data.
                for tp, recs in polled.items():
                    consumer.seek(tp, recs[0].offset)
                self.state = ConsumerState.STALLED
                self.last_error = repr(exc)
                log.error(
                    "batch failed after retries; rewinding, not committing",
                    exc_info=True,
                    extra={"positions": {str(tp): recs[0].offset for tp, recs in polled.items()}},
                )
                return False
            offsets = {tp: recs[-1].offset + 1 for tp, recs in polled.items()}
            try:
                await consumer.commit(offsets)
            except (CommitFailedError, IllegalStateError) as exc:
                # Lost the partitions in a rebalance. The writes are done and
                # idempotent; the new owner will redeliver from the last commit.
                # Not a Kafka outage: keep the clients.
                log.info(
                    "commit lost to a rebalance; batch will be redelivered",
                    extra={"error": repr(exc), "records": len(records)},
                )
                return True
            self.state = ConsumerState.RUNNING
            self.last_error = None
            self._last_commit = time.monotonic()
            log.debug("committed", extra={"offsets": {str(tp): o for tp, o in offsets.items()}})
            return True

    async def sleep_unless_stopping(self, seconds: float) -> None:
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(self.stopping.wait(), timeout=seconds)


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


async def ensure_indexes_with_retry(
    repo: TaskRepository,
    *,
    stopping: asyncio.Event | None = None,
    on_error: Callable[[str], None] | None = None,
    on_ready: Callable[[], None] | None = None,
) -> bool:
    """Retry until the indexes exist (True), or until `stopping` is set
    (False). Mongo being down only delays this; it never crashes the process.
    A blocked build (e.g. duplicate ids) is logged as an ERROR with its cause
    and retried slowly, so it recovers once an operator fixes the data."""
    attempt = 0
    while stopping is None or not stopping.is_set():
        try:
            await repo.ensure_indexes()
            if on_ready is not None:
                on_ready()
            return True
        except Exception as exc:
            attempt += 1
            blocked = isinstance(exc, IndexBuildBlocked)
            delay = 30.0 if blocked else backoff_delay(min(attempt, 6), 0.5, 10.0)
            if on_error is not None:
                on_error(repr(exc))
            log.log(
                logging.ERROR if blocked else logging.WARNING,
                "unique index on tasks.id cannot be built"
                if blocked
                else "cannot ensure indexes yet",
                exc_info=True,
                extra={"retry_in_s": round(delay, 2)},
            )
            if stopping is None:
                await asyncio.sleep(delay)
            else:
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(stopping.wait(), timeout=delay)
    return False


async def run_ingestion(
    consumer: TaskEventConsumer,
    repo: TaskRepository,
    on_index_ready: Callable[[], None] | None = None,
) -> None:
    """Consume only once the unique index exists, so concurrent upserts can
    never duplicate a task."""
    consumer.state = ConsumerState.WAITING_FOR_INDEX

    def note(error: str) -> None:
        consumer.last_error = error

    if await ensure_indexes_with_retry(
        repo, stopping=consumer.stopping, on_error=note, on_ready=on_index_ready
    ):
        consumer.last_error = None
        await consumer.run()
    else:
        consumer.state = ConsumerState.STOPPED


def watch_ingestion(consumer: TaskEventConsumer, task: asyncio.Task[Any]) -> None:
    """Never let the ingestion task die silently: log it and report FAILED."""

    def done(t: asyncio.Task[Any]) -> None:
        if t.cancelled() or t.exception() is None:
            return
        consumer.state = ConsumerState.FAILED
        consumer.last_error = repr(t.exception())
        log.error("ingestion task crashed", exc_info=t.exception())

    task.add_done_callback(done)


async def stop_ingestion(
    consumer: TaskEventConsumer, task: asyncio.Task[Any], timeout_s: float = 15.0
) -> None:
    """Graceful: let the in-flight batch finish and commit, then leave the
    group. Never raises, so the caller's own cleanup always runs."""
    consumer.stop()
    try:
        await asyncio.wait_for(asyncio.shield(task), timeout=timeout_s)
    except TimeoutError:
        log.warning("ingestion did not stop in time; cancelling")
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
    except asyncio.CancelledError:
        raise
    except Exception:
        log.debug("ingestion task had failed (already logged)", exc_info=True)
