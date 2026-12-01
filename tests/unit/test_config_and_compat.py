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


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("INGEST_WRITE_ATTEMPTS", "0"),
        ("INGEST_BATCH_MAX_RECORDS", "0"),
        ("LOG_LEVEL", "verbose"),
        ("REDIS_SOCKET_TIMEOUT_S", "0"),
        ("MONGO_SERVER_SELECTION_TIMEOUT_MS", "-1"),
        ("INGEST_POLL_TIMEOUT_MS", "-5"),
        ("CHAIN_MAX_DEPTH", "0"),
    ],
)
def test_invalid_settings_fail_fast_with_the_field_name(
    monkeypatch: pytest.MonkeyPatch, name: str, value: str
) -> None:
    from pydantic import ValidationError

    monkeypatch.setenv(name, value)

    with pytest.raises(ValidationError, match=name.lower()):
        Settings(_env_file=None)


def test_log_level_is_case_insensitive(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LOG_LEVEL", "debug")

    assert Settings(_env_file=None).log_level == "DEBUG"


def test_text_logs_keep_context_fields() -> None:
    import logging

    from app.log import TextFormatter

    record = logging.makeLogRecord(
        {"msg": "poison message -> DLQ", "levelname": "WARNING", "partition": 2, "offset": 41}
    )

    line = TextFormatter().format(record)

    assert "partition=2" in line
    assert "offset=41" in line


def test_uvicorn_logs_go_through_the_service_formatter() -> None:
    """uvicorn installs its own plain-text handlers before the app starts;
    with LOG_JSON its startup, error and access lines must be JSON too."""
    import logging

    from app.log import JsonFormatter, configure_logging

    root = logging.getLogger()
    saved = root.handlers[:], root.level
    uv = [logging.getLogger(n) for n in ("uvicorn", "uvicorn.error", "uvicorn.access")]
    saved_uv = [(lg.handlers[:], lg.propagate) for lg in uv]
    for lg in uv:
        lg.addHandler(logging.StreamHandler())
        lg.propagate = False
    try:
        configure_logging("INFO", json_output=True)

        assert all(lg.handlers == [] and lg.propagate for lg in uv)
        assert isinstance(root.handlers[0].formatter, JsonFormatter)
    finally:
        root.handlers[:], level = saved
        root.setLevel(level)
        for lg, (handlers, propagate) in zip(uv, saved_uv, strict=True):
            lg.handlers[:] = handlers
            lg.propagate = propagate


def test_access_log_lines_are_structured() -> None:
    import json
    import logging

    from app.log import JsonFormatter

    record = logging.LogRecord(
        "uvicorn.access",
        logging.INFO,
        __file__,
        1,
        '%s - "%s %s HTTP/%s" %d',
        ("127.0.0.1:5000", "GET", "/tasks/a/dependency-chain", "1.1", 200),
        None,
    )

    out = json.loads(JsonFormatter().format(record))

    assert out["msg"] == '127.0.0.1:5000 - "GET /tasks/a/dependency-chain HTTP/1.1" 200'
    assert out["method"] == "GET"
    assert out["path"] == "/tasks/a/dependency-chain"
    assert out["status"] == 200
    assert out["client"] == "127.0.0.1:5000"


def test_uvicorn_terminal_colour_copies_are_not_logged() -> None:
    import json
    import logging

    from app.log import JsonFormatter, TextFormatter

    record = logging.makeLogRecord(
        {
            "name": "uvicorn.error",
            "msg": "Finished server process [%d]",
            "args": (1,),
            "color_message": "Finished server process [\x1b[36m%d\x1b[0m]",
        }
    )

    assert "color_message" not in json.loads(JsonFormatter().format(record))
    assert "\x1b[" not in TextFormatter().format(record)
