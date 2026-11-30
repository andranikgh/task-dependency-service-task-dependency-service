from __future__ import annotations

from typing import Any

import pytest
from httpx import AsyncClient

from tests.integration.conftest import app_client
from tests.integration.helpers import eventually

pytestmark = pytest.mark.integration


async def seed(mongo_db: Any, *pairs: tuple[str, str | None]) -> None:
    """Insert raw documents the way any external writer would (ObjectId _id)."""
    await mongo_db["tasks"].insert_many(
        [{"id": i, "title": i.upper(), "parent_task_id": p} for i, p in pairs]
    )


def chain_ids(body: dict[str, Any]) -> list[str]:
    return [t["id"] for t in body["chain"]]


async def test_root_returns_empty_complete_chain(api: AsyncClient, mongo_db: Any) -> None:
    await seed(mongo_db, ("root", None))

    resp = await api.get("/tasks/root/dependency-chain")

    assert resp.status_code == 200
    assert resp.json() == {"task_id": "root", "chain": [], "complete": True, "issue": None}


async def test_unknown_task_is_404(api: AsyncClient) -> None:
    resp = await api.get("/tasks/nope/dependency-chain")

    assert resp.status_code == 404
    assert resp.json() == {"detail": "Task not found"}


async def test_full_chain_nearest_first_up_to_root(api: AsyncClient, mongo_db: Any) -> None:
    await seed(mongo_db, ("d", "c"), ("a", None), ("c", "b"), ("b", "a"))

    body = (await api.get("/tasks/d/dependency-chain")).json()

    assert chain_ids(body) == ["c", "b", "a"]
    assert body["chain"][0] == {"id": "c", "title": "C", "parent_task_id": "b"}
    assert body["complete"] is True


async def test_missing_ancestor_is_reported_not_an_error(api: AsyncClient, mongo_db: Any) -> None:
    await seed(mongo_db, ("c", "b"), ("b", "a-not-yet-arrived"))

    resp = await api.get("/tasks/c/dependency-chain")

    assert resp.status_code == 200
    assert resp.json() == {
        "task_id": "c",
        "chain": [{"id": "b", "title": "B", "parent_task_id": "a-not-yet-arrived"}],
        "complete": False,
        "issue": "missing_ancestor",
    }


@pytest.mark.parametrize(
    ("pairs", "start", "expected"),
    [
        ([("s", "s")], "s", []),
        ([("x", "y"), ("y", "x")], "x", ["y"]),
        ([("a", "b"), ("b", "c"), ("c", "d"), ("d", "a"), ("t", "a")], "t", ["a", "b", "c", "d"]),
    ],
    ids=["self-parent", "two-cycle", "long-cycle-with-tail"],
)
async def test_cycles_terminate_with_cycle_detected(
    api: AsyncClient,
    mongo_db: Any,
    pairs: list[tuple[str, str | None]],
    start: str,
    expected: list[str],
) -> None:
    await seed(mongo_db, *pairs)

    body = (await api.get(f"/tasks/{start}/dependency-chain")).json()

    assert chain_ids(body) == expected
    assert body["complete"] is False
    assert body["issue"] == "cycle_detected"


@pytest.mark.parametrize(
    ("ancestors", "complete", "issue"),
    [(4, True, None), (5, True, None), (6, False, "max_depth_exceeded")],
)
async def test_depth_cap_is_configurable(
    service_env: None, mongo_db: Any, ancestors: int, complete: bool, issue: str | None
) -> None:
    await seed(mongo_db, *[(f"t{i}", f"t{i - 1}" if i else None) for i in range(ancestors + 1)])

    async with app_client(CHAIN_MAX_DEPTH="5", CHAIN_SEGMENT_SIZE="2") as api:
        body = (await api.get(f"/tasks/t{ancestors}/dependency-chain")).json()

    assert len(body["chain"]) == min(ancestors, 5)
    assert body["complete"] is complete
    assert body["issue"] == issue


async def test_existing_get_task_is_unchanged_next_to_the_new_route(
    api: AsyncClient, mongo_db: Any
) -> None:
    await seed(mongo_db, ("b", "a"))

    assert (await api.get("/tasks/b")).json() == {"id": "b", "title": "B", "parent_task_id": "a"}


async def test_chain_lookups_use_the_unique_id_index(api: AsyncClient, mongo_db: Any) -> None:
    """explain() only shows the outer $match, so we also prove that the
    recursive $graphLookup probes go through the index: its access counter
    must grow by at least one per ancestor, and the outer plan is an IXSCAN."""
    n = 60
    await seed(mongo_db, *[(f"t{i}", f"t{i - 1}" if i else None) for i in range(n + 1)])

    async def index_ready() -> bool:
        return "uniq_id" in await mongo_db["tasks"].index_information()

    await eventually(index_ready)  # created in the background by the lifespan

    async def uniq_id_accesses() -> int:
        stats = await (await mongo_db["tasks"].aggregate([{"$indexStats": {}}])).to_list(None)
        return int(next(s["accesses"]["ops"] for s in stats if s["name"] == "uniq_id"))

    before = await uniq_id_accesses()
    body = (await api.get(f"/tasks/t{n}/dependency-chain")).json()
    after = await uniq_id_accesses()

    assert len(body["chain"]) == n
    assert after - before >= n

    plan = await mongo_db.command(
        "explain",
        {
            "aggregate": "tasks",
            "pipeline": [
                {"$match": {"id": f"t{n}"}},
                {
                    "$graphLookup": {
                        "from": "tasks",
                        "startWith": "$parent_task_id",
                        "connectFromField": "parent_task_id",
                        "connectToField": "id",
                        "as": "a",
                    }
                },
            ],
            "cursor": {},
        },
    )
    assert "IXSCAN" in str(plan)
    assert "uniq_id" in str(plan)
    assert "COLLSCAN" not in str(plan)
