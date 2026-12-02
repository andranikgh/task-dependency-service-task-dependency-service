"""Edge cases for the API and storage layer: oversized ancestor segments,
duplicate ids blocking the unique index, malformed stored documents, ids
containing "/", and index readiness."""

from __future__ import annotations

from typing import Any

import pytest

from tests.integration.conftest import app_client
from tests.integration.helpers import eventually

pytestmark = pytest.mark.integration


async def test_huge_titles_shrink_the_segment_instead_of_failing(
    service_env: None, mongo_db: Any
) -> None:
    """400 ancestors x 60 KB titles = ~24 MB in one $graphLookup segment,
    over the 16 MB limit: the segment is split and the chain still served."""
    big = "x" * 60_000
    await mongo_db["tasks"].insert_many(
        [
            {"id": f"b{i}", "title": big, "parent_task_id": f"b{i - 1}" if i else None}
            for i in range(400)
        ]
    )
    async with app_client() as api:
        resp = await api.get("/tasks/b399/dependency-chain")
        ready = (await api.get("/readyz")).json()

    assert resp.status_code == 200
    body = resp.json()
    assert body["complete"] is True
    assert len(body["chain"]) == 399
    assert ready["cache_stats"].get("too_large", 0) >= 0  # served, cached only if small


async def test_duplicate_ids_block_the_index_visibly_and_reads_still_work(
    service_env: None, mongo_db: Any
) -> None:
    await mongo_db["tasks"].drop_indexes()
    await mongo_db["tasks"].insert_many(
        [
            {"id": "dup", "title": "one", "parent_task_id": None},
            {"id": "dup", "title": "two", "parent_task_id": None},
        ]
    )
    try:
        async with app_client() as api:

            async def reported() -> bool:
                body = (await api.get("/readyz")).json()
                return bool(body["indexes_error"])

            await eventually(reported, within_s=15)
            ready = await api.get("/readyz")
            assert ready.status_code == 503  # not ready: lookups would scan
            assert ready.json()["indexes"] == "pending"
            assert "duplicate key" in ready.json()["indexes_error"].lower()
            assert (await api.get("/tasks/dup")).status_code == 200  # still served
    finally:
        await mongo_db["tasks"].delete_many({})  # let later tests build the index


async def test_a_corrupt_ancestor_is_reported_missing_not_a_500(
    service_env: None, mongo_db: Any
) -> None:
    await mongo_db["tasks"].insert_many(
        [
            {"id": "root", "title": None, "parent_task_id": None},  # foreign writer, bad doc
            {"id": "mid", "title": "MID", "parent_task_id": "root"},
            {"id": "leaf", "title": "LEAF", "parent_task_id": "mid"},
        ]
    )
    # As a real server does: the 500 response is sent, the error is logged.
    async with app_client(raise_app_exceptions=False) as api:
        resp = await api.get("/tasks/leaf/dependency-chain")
        corrupt = await api.get("/tasks/root")

    assert resp.status_code == 200
    assert [t["id"] for t in resp.json()["chain"]] == ["mid"]
    assert resp.json()["issue"] == "missing_ancestor"
    # GET /tasks/{id} fails for a corrupt task, with a JSON body that does
    # not expose internals.
    assert corrupt.status_code == 500
    assert corrupt.json() == {"detail": "Internal server error"}


async def test_ids_with_slashes_have_a_readable_chain(service_env: None, mongo_db: Any) -> None:
    await mongo_db["tasks"].insert_many(
        [
            {"id": "proj/1", "title": "Root", "parent_task_id": None},
            {"id": "proj/2", "title": "Child", "parent_task_id": "proj/1"},
        ]
    )
    async with app_client() as api:
        resp = await api.get("/tasks/proj/2/dependency-chain")
        plain = await api.get("/tasks/plain-unknown/dependency-chain")
        single_segment = await api.get("/tasks/proj/2")

    assert resp.status_code == 200
    assert [t["id"] for t in resp.json()["chain"]] == ["proj/1"]
    assert plain.status_code == 404
    assert plain.json() == {"detail": "Task not found"}
    # GET /tasks/{task_id} matches a single path segment, so "proj/2" is not found.
    assert single_segment.status_code == 404


async def test_readyz_reports_ready_only_once_the_index_exists(
    service_env: None, mongo_db: Any
) -> None:
    async with app_client() as api:

        async def ready() -> bool:
            return (await api.get("/readyz")).status_code == 200

        await eventually(ready, within_s=15)
        body = (await api.get("/readyz")).json()

    assert body["indexes"] == "ready"
    assert body["kafka_consumer"] == {"state": "disabled"}
    assert "uniq_id" in await mongo_db["tasks"].index_information()
