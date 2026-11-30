from __future__ import annotations

from typing import Annotated, cast

from fastapi import Depends, Request

from app.config import Settings
from app.ports import ChainCache, TaskRepository


def get_repository(request: Request) -> TaskRepository:
    return cast(TaskRepository, request.app.state.repo)


def get_app_settings(request: Request) -> Settings:
    return cast(Settings, request.app.state.settings)


def get_cache(request: Request) -> ChainCache:
    return cast(ChainCache, request.app.state.cache)


Repo = Annotated[TaskRepository, Depends(get_repository)]
AppSettings = Annotated[Settings, Depends(get_app_settings)]
Cache = Annotated[ChainCache, Depends(get_cache)]
