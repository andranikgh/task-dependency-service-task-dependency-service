from __future__ import annotations

from typing import Annotated, cast

from fastapi import Depends, Request

from app.config import Settings
from app.ports import TaskRepository


def get_repository(request: Request) -> TaskRepository:
    return cast(TaskRepository, request.app.state.repo)


def get_app_settings(request: Request) -> Settings:
    return cast(Settings, request.app.state.settings)


Repo = Annotated[TaskRepository, Depends(get_repository)]
AppSettings = Annotated[Settings, Depends(get_app_settings)]
