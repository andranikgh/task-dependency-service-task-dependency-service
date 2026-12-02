from __future__ import annotations

from typing import Annotated

from fastapi import Depends, Request

from app.config import Settings
from app.ports import ChainCache, TaskRepository
from app.state import app_state


def get_repository(request: Request) -> TaskRepository:
    return app_state(request.app).repo


def get_app_settings(request: Request) -> Settings:
    return app_state(request.app).settings


def get_cache(request: Request) -> ChainCache:
    return app_state(request.app).cache


Repo = Annotated[TaskRepository, Depends(get_repository)]
AppSettings = Annotated[Settings, Depends(get_app_settings)]
Cache = Annotated[ChainCache, Depends(get_cache)]
