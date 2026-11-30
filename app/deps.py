from __future__ import annotations

from typing import Annotated, cast

from fastapi import Depends, Request

from app.ports import TaskRepository


def get_repository(request: Request) -> TaskRepository:
    return cast(TaskRepository, request.app.state.repo)


Repo = Annotated[TaskRepository, Depends(get_repository)]
