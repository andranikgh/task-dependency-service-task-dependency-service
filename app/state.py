"""Typed application state, shared by the lifespan, dependencies and /readyz."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import cast

from fastapi import FastAPI

from app.config import Settings
from app.ingest import TaskEventConsumer
from app.ports import ChainCache, TaskRepository


@dataclass
class IndexStatus:
    ready: bool = False
    last_error: str | None = None

    def failed(self, error: str) -> None:
        self.last_error = error


@dataclass
class AppState:
    settings: Settings
    repo: TaskRepository
    cache: ChainCache
    consumer: TaskEventConsumer | None
    indexes: IndexStatus = field(default_factory=IndexStatus)


def app_state(app: FastAPI) -> AppState:
    return cast(AppState, app.state.services)
