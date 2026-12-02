from __future__ import annotations

import json

import pytest

from app.events import Poison, Record, TaskEvent, parse, plan_batch


def rec(value: object, offset: int = 0, *, raw: bool = False) -> Record:
    body = value if raw else json.dumps(value).encode()
    assert body is None or isinstance(body, bytes)
    return Record(topic="tasks.events", partition=0, offset=offset, key=None, value=body)


def test_valid_event_parses() -> None:
    e = parse(rec({"id": "a", "title": "A", "parent_task_id": "p"}))

    assert e == TaskEvent(id="a", title="A", parent_task_id="p")


def test_missing_parent_means_root() -> None:
    e = parse(rec({"id": "a", "title": "A"}))

    assert isinstance(e, TaskEvent)
    assert e.parent_task_id is None


def test_empty_string_parent_is_normalized_to_root() -> None:
    e = parse(rec({"id": "a", "title": "A", "parent_task_id": ""}))

    assert isinstance(e, TaskEvent)
    assert e.parent_task_id is None


def test_unknown_fields_are_ignored() -> None:
    e = parse(rec({"id": "a", "title": "A", "parent_task_id": None, "priority": 3}))

    assert isinstance(e, TaskEvent)


@pytest.mark.parametrize(
    ("value", "why"),
    [
        (b"not json", "invalid JSON"),
        (None, "tombstone / empty value"),
        (b"[]", "not an object"),
        (json.dumps({"title": "no id"}).encode(), "missing id"),
        (json.dumps({"id": "", "title": "x"}).encode(), "empty id"),
        (json.dumps({"id": "   ", "title": "x"}).encode(), "blank id"),
        (json.dumps({"id": 42, "title": "x"}).encode(), "non-string id (strict)"),
        (json.dumps({"id": "a"}).encode(), "missing title"),
        (json.dumps({"id": "a", "title": "x", "parent_task_id": 7}).encode(), "non-string parent"),
    ],
)
def test_malformed_messages_are_poison(value: bytes | None, why: str) -> None:
    result = parse(rec(value, raw=True))

    assert isinstance(result, Poison), why
    assert result.error


def test_plan_batch_keeps_last_event_per_id_in_order() -> None:
    records = [
        rec({"id": "a", "title": "v1"}, 0),
        rec({"id": "b", "title": "b"}, 1),
        rec({"id": "a", "title": "v2", "parent_task_id": "b"}, 2),
    ]

    batch = plan_batch(records)

    assert [(e.id, e.title) for e in batch.events] == [("b", "b"), ("a", "v2")]
    assert batch.poison == []


def test_plan_batch_separates_poison_and_keeps_offsets() -> None:
    batch = plan_batch([rec({"id": "a", "title": "A"}, 5), rec(b"{oops", 6, raw=True)])

    assert [e.id for e in batch.events] == ["a"]
    assert [p.record.offset for p in batch.poison] == [6]


@pytest.mark.parametrize("blank", ["", " ", "\t\n"])
def test_blank_parent_is_normalized_to_root(blank: str) -> None:
    e = parse(rec({"id": "a", "title": "A", "parent_task_id": blank}))

    assert isinstance(e, TaskEvent)
    assert e.parent_task_id is None


def test_unicode_and_long_values_are_accepted_verbatim() -> None:
    title = "Überprüfung ✅ " * 140  # 1960 characters: within the bound
    e = parse(rec({"id": "проект-42", "title": title}))

    assert isinstance(e, TaskEvent)
    assert (e.id, e.title) == ("проект-42", title)


def test_poison_error_names_the_root_when_the_payload_is_not_an_object() -> None:
    result = parse(rec(b"[]", raw=True))

    assert isinstance(result, Poison)
    assert result.error.startswith("<root>")


@pytest.mark.parametrize(
    ("event", "field"),
    [
        ({"id": "a", "title": "x" * 2001}, "title"),
        ({"id": "a" * 513, "title": "x"}, "id"),
        ({"id": "a", "title": "x", "parent_task_id": "p" * 513}, "parent_task_id"),
        ({"id": "a", "title": "x", "version": -1}, "version"),
        ({"id": "a", "title": "x", "version": "7"}, "version"),
    ],
)
def test_out_of_bounds_events_are_poison_with_the_reason(
    event: dict[str, object], field: str
) -> None:
    result = parse(rec(event))

    assert isinstance(result, Poison)
    assert result.error.startswith(field)


def test_bounds_are_inclusive() -> None:
    e = parse(rec({"id": "a" * 512, "title": "x" * 2000, "version": 0}))

    assert isinstance(e, TaskEvent)


def test_plan_batch_keeps_the_highest_version_regardless_of_order() -> None:
    batch = plan_batch(
        [
            rec({"id": "a", "title": "v3", "version": 3}, 0),
            rec({"id": "a", "title": "v1", "version": 1}, 1),  # late replay of an old version
            rec({"id": "a", "title": "v2", "version": 2}, 2),
        ]
    )

    assert [(e.title, e.version) for e in batch.events] == [("v3", 3)]


def test_plan_batch_without_versions_keeps_arrival_order() -> None:
    batch = plan_batch(
        [rec({"id": "a", "title": "first", "version": 9}, 0), rec({"id": "a", "title": "last"}, 1)]
    )

    assert [e.title for e in batch.events] == ["last"]


def test_an_equal_version_is_a_replay_and_keeps_the_first() -> None:
    batch = plan_batch(
        [
            rec({"id": "a", "title": "first", "version": 5}, 0),
            rec({"id": "a", "title": "again", "version": 5}, 1),
        ]
    )

    assert [e.title for e in batch.events] == ["first"]
