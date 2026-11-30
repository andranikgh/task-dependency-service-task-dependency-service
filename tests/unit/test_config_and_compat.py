from __future__ import annotations

import importlib

import pytest

from app.config import Settings


def test_settings_read_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MONGODB_URL", "mongodb://elsewhere:1")
    monkeypatch.setenv("MONGO_SERVER_SELECTION_TIMEOUT_MS", "123")

    s = Settings(_env_file=None)

    assert s.mongodb_url == "mongodb://elsewhere:1"
    assert s.mongo_server_selection_timeout_ms == 123


def test_settings_have_bounded_timeouts_by_default() -> None:
    s = Settings(_env_file=None)

    assert 0 < s.mongo_server_selection_timeout_ms <= 5000
    assert 0 < s.redis_socket_timeout_s <= 1


def test_importing_app_db_creates_no_clients() -> None:
    db = importlib.reload(importlib.import_module("app.db"))

    assert db._cache == {}


def test_app_db_still_exports_legacy_names() -> None:
    db = importlib.import_module("app.db")

    assert db.tasks_collection.name == "tasks"
    assert db.db.name == "taskdb"
    assert db.mongo_client is db.db.client
    assert db.redis_client is not None


def test_legacy_settings_import_still_works() -> None:
    from app.config import settings

    assert isinstance(settings, Settings)


def test_public_entrypoints_importable() -> None:
    from app.main import app
    from app.models import Task

    assert app.title == "Task Dependency Service"
    assert Task(id="x", title="t").parent_task_id is None
