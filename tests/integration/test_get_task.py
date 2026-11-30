"""Tests for GET /tasks/{task_id}: path, response shape, and the 404 body."""

from __future__ import annotations

from typing import Any

import pytest
from httpx import AsyncClient

pytestmark = pytest.mark.integration


async def test_get_task_returns_stored_task(api: AsyncClient, mongo_db: Any) -> None:
    await mongo_db["tasks"].insert_one({"id": "t1", "title": "Write spec", "parent_task_id": None})

    resp = await api.get("/tasks/t1")

    assert resp.status_code == 200
    assert resp.json() == {"id": "t1", "title": "Write spec", "parent_task_id": None}


async def test_get_task_returns_parent_reference(api: AsyncClient, mongo_db: Any) -> None:
    await mongo_db["tasks"].insert_one({"id": "t2", "title": "Build", "parent_task_id": "t1"})

    resp = await api.get("/tasks/t2")

    assert resp.status_code == 200
    assert resp.json()["parent_task_id"] == "t1"


async def test_get_task_response_has_exactly_the_task_fields(
    api: AsyncClient, mongo_db: Any
) -> None:
    await mongo_db["tasks"].insert_one(
        {"id": "t3", "title": "Ship", "parent_task_id": None, "extra": "not exposed"}
    )

    resp = await api.get("/tasks/t3")

    assert set(resp.json()) == {"id", "title", "parent_task_id"}


async def test_get_task_404(api: AsyncClient) -> None:
    resp = await api.get("/tasks/does-not-exist")

    assert resp.status_code == 404
    assert resp.json() == {"detail": "Task not found"}
