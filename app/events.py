"""Incoming task events: schema and batch planning (pure, no I/O)."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator

MAX_ID_LENGTH = 512
MAX_TITLE_LENGTH = 2000


class TaskEvent(BaseModel):
    """One message on `tasks.events`.

    - `id` must be a non-blank string; non-string ids are rejected (strict).
    - A blank `parent_task_id` ("" or whitespace) means "no dependency" (a
      root): upstream tools commonly send empty strings for unset fields.
    - Unknown fields are ignored, so upstream can add fields without breaking us.
    - Optional `version` (a non-negative integer, e.g. an upstream revision
      or an updated-at timestamp in ms): when present, an event never
      overwrites a stored task with an equal or higher version, so a replay
      of an *old* event cannot revert a newer one. Events without a version
      are applied in arrival order (last write wins).
    - Size bounds at the boundary (oversized events go to the DLQ with the
      reason): they bound memory and response size (cap x title length).
    """

    model_config = ConfigDict(extra="ignore", strict=True, frozen=True)

    id: str = Field(min_length=1, max_length=MAX_ID_LENGTH)
    title: str = Field(max_length=MAX_TITLE_LENGTH)
    parent_task_id: str | None = Field(default=None, max_length=MAX_ID_LENGTH)
    version: int | None = Field(default=None, ge=0)

    @field_validator("id")
    @classmethod
    def _id_not_blank(cls, v: str) -> str:
        if not v.strip():
            raise ValueError("id must not be blank")
        return v

    @field_validator("parent_task_id", mode="before")
    @classmethod
    def _blank_parent_is_root(cls, v: object) -> object:
        return None if isinstance(v, str) and not v.strip() else v


@dataclass(frozen=True)
class Record:
    """The parts of a Kafka record that ingestion cares about."""

    topic: str
    partition: int
    offset: int
    key: bytes | None
    value: bytes | None


@dataclass(frozen=True)
class Poison:
    record: Record
    error: str


@dataclass
class Batch:
    events: list[TaskEvent] = field(default_factory=list)
    poison: list[Poison] = field(default_factory=list)


def parse(record: Record) -> TaskEvent | Poison:
    if record.value is None:
        return Poison(record, "empty message value")
    try:
        return TaskEvent.model_validate_json(record.value)
    except ValidationError as exc:
        errors = "; ".join(
            f"{'.'.join(str(p) for p in e['loc']) or '<root>'}: {e['msg']}" for e in exc.errors()
        )
        return Poison(record, errors[:1000])


def supersedes(new: TaskEvent, old: TaskEvent) -> bool:
    """Whether `new` (arriving after `old`) should replace it: by version
    when both carry one (an *equal* version is a replay of the same revision
    and keeps what is already there, exactly as the store does), otherwise
    by arrival order."""
    if new.version is not None and old.version is not None:
        return new.version > old.version
    return True


def plan_batch(records: Iterable[Record]) -> Batch:
    """Split records into valid events and poison messages.

    Valid events are deduplicated to **one per id**: the highest version, or
    the last one in input order when unversioned. Without this, an unordered
    bulk write could apply an older update after a newer one from the same
    batch.
    """
    batch = Batch()
    latest: dict[str, TaskEvent] = {}
    for record in records:
        parsed = parse(record)
        if isinstance(parsed, Poison):
            batch.poison.append(parsed)
            continue
        current = latest.get(parsed.id)
        if current is None or supersedes(parsed, current):
            latest.pop(parsed.id, None)  # re-insert so dict order = last accepted
            latest[parsed.id] = parsed
    batch.events = list(latest.values())
    return batch
