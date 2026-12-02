"""End to end: events on Kafka -> in-process consumer -> MongoDB -> HTTP."""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any

import pytest
from httpx import AsyncClient

from scripts.produce_events import chain, cycle
from tests.integration.conftest import app_client
from tests.integration.helpers import (
    committed_offsets,
    create_topics,
    eventually,
    produce,
    uid,
)

pytestmark = pytest.mark.integration


@pytest.fixture
async def stack(
    service_env: None, mongo_db: Any, kafka_bootstrap: str
) -> AsyncIterator[tuple[AsyncClient, str]]:
    topic = uid("e2e")
    group = uid("group")
    await create_topics(kafka_bootstrap, topic, f"{topic}.dlq")
    async with app_client(
        INGEST_ENABLED="true",
        KAFKA_BOOTSTRAP_SERVERS=kafka_bootstrap,
        KAFKA_TOPIC=topic,
        KAFKA_DLQ_TOPIC=f"{topic}.dlq",
        KAFKA_GROUP_ID=group,
        KAFKA_METADATA_MAX_AGE_MS="1000",
        INGEST_POLL_TIMEOUT_MS="200",
    ) as api:
        GROUPS[topic] = group
        yield api, topic


GROUPS: dict[str, str] = {}


async def all_consumed(bootstrap: str, topic: str, n: int) -> None:
    """Wait until the app's consumer group has committed `n` records."""

    async def done() -> bool:
        offsets = await committed_offsets(bootstrap, GROUPS[topic])
        return sum(offsets.values()) >= n

    await eventually(done)


async def chain_of(api: AsyncClient, task_id: str) -> dict[str, Any]:
    resp = await api.get(f"/tasks/{task_id}/dependency-chain")
    assert resp.status_code == 200, resp.text
    body: dict[str, Any] = resp.json()
    return body


async def wait_for_task(api: AsyncClient, task_id: str) -> None:
    async def present() -> bool:
        return (await api.get(f"/tasks/{task_id}")).status_code == 200

    await eventually(present)


async def test_child_before_parent_is_incomplete_then_correct(
    stack: tuple[AsyncClient, str], kafka_bootstrap: str
) -> None:
    api, topic = stack
    root, mid, leaf = chain("ooo", 3)

    await produce(kafka_bootstrap, topic, [leaf])
    await wait_for_task(api, leaf["id"])
    early = await chain_of(api, leaf["id"])
    assert early == {
        "task_id": leaf["id"],
        "chain": [],
        "complete": False,
        "issue": "missing_ancestor",
    }

    await produce(kafka_bootstrap, topic, [root])  # the grandparent, still before the parent
    await wait_for_task(api, root["id"])
    assert (await chain_of(api, leaf["id"]))["issue"] == "missing_ancestor"

    await produce(kafka_bootstrap, topic, [mid])
    await wait_for_task(api, mid["id"])
    final = await chain_of(api, leaf["id"])
    assert final == {"task_id": leaf["id"], "chain": [mid, root], "complete": True, "issue": None}


async def test_replayed_events_give_an_identical_result(
    stack: tuple[AsyncClient, str], kafka_bootstrap: str, mongo_db: Any
) -> None:
    api, topic = stack
    events = chain("rep", 6)
    await produce(kafka_bootstrap, topic, events)
    await all_consumed(kafka_bootstrap, topic, len(events))
    first = await chain_of(api, "rep-5")

    await produce(kafka_bootstrap, topic, events * 3)
    # Every replay is consumed and committed (they span several partitions,
    # so waiting for one id or a marker event would not prove that).
    await all_consumed(kafka_bootstrap, topic, len(events) * 4)

    assert await chain_of(api, "rep-5") == first
    assert first["complete"] is True
    assert len(first["chain"]) == 5
    assert await mongo_db["tasks"].count_documents({"id": {"$regex": "^rep-[0-9]"}}) == 6


async def test_cycle_scenario_never_hangs_or_errors(
    stack: tuple[AsyncClient, str], kafka_bootstrap: str
) -> None:
    api, topic = stack
    events = cycle("cyc")
    await produce(kafka_bootstrap, topic, events)
    await all_consumed(kafka_bootstrap, topic, len(events))

    below = await chain_of(api, "cyc-below")
    selfp = await chain_of(api, "cyc-self")

    assert [t["id"] for t in below["chain"]] == ["cyc-a", "cyc-c", "cyc-b"]
    assert below["issue"] == "cycle_detected"
    assert selfp == {
        "task_id": "cyc-self",
        "chain": [],
        "complete": False,
        "issue": "cycle_detected",
    }


async def test_root_and_unknown(stack: tuple[AsyncClient, str], kafka_bootstrap: str) -> None:
    api, topic = stack
    await produce(
        kafka_bootstrap, topic, [{"id": "lonely", "title": "Root", "parent_task_id": None}]
    )
    await wait_for_task(api, "lonely")

    assert (await chain_of(api, "lonely"))["chain"] == []
    assert (await api.get("/tasks/missing/dependency-chain")).status_code == 404
