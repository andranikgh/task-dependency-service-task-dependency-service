"""Incoming task events: schema and batch planning (pure, no I/O)."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator


class TaskEvent(BaseModel):
    """One message on `tasks.events`.

    - `id` must be a non-blank string; non-string ids are rejected (strict).
    - `parent_task_id` of "" is treated as "no dependency" (a root): upstream
      tools commonly send empty strings for unset fields.
    - Unknown fields are ignored, so upstream can add fields without breaking us.
    """

    model_config = ConfigDict(extra="ignore", strict=True, frozen=True)

    id: str = Field(min_length=1)
    title: str
    parent_task_id: str | None = None

    @field_validator("id")
    @classmethod
    def _id_not_blank(cls, v: str) -> str:
        if not v.strip():
            raise ValueError("id must not be blank")
        return v

    @field_validator("parent_task_id", mode="before")
    @classmethod
    def _empty_parent_is_root(cls, v: object) -> object:
        return None if v == "" else v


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


def plan_batch(records: Iterable[Record]) -> Batch:
    """Split records into valid events and poison messages.

    Valid events are deduplicated **keeping the last one per id** (in input
    order). Without this, an unordered bulk write could apply an older update
    after a newer one from the same batch.
    """
    batch = Batch()
    latest: dict[str, TaskEvent] = {}
    for record in records:
        parsed = parse(record)
        if isinstance(parsed, Poison):
            batch.poison.append(parsed)
        else:
            latest.pop(parsed.id, None)  # re-insert so dict order = last occurrence
            latest[parsed.id] = parsed
    batch.events = list(latest.values())
    return batch


def event_ids(events: Sequence[TaskEvent]) -> list[str]:
    return [e.id for e in events]
