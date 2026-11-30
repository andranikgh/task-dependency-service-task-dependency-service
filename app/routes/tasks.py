from typing import Any

from fastapi import APIRouter, HTTPException

from app.chain import dependency_chain
from app.deps import AppSettings, Cache, Repo
from app.models import ChainResponse, ErrorDetail, Task

router = APIRouter(prefix="/tasks", tags=["tasks"])

UNAVAILABLE: dict[int | str, dict[str, Any]] = {
    503: {
        "model": ErrorDetail,
        "description": "Task store temporarily unavailable; retry after `Retry-After` seconds",
    }
}
NOT_FOUND: dict[int | str, dict[str, Any]] = {
    404: {"model": ErrorDetail, "description": "No task with this id"},
    **UNAVAILABLE,
}


@router.get("/{task_id}", response_model=Task, responses=NOT_FOUND)
async def get_task(task_id: str, repo: Repo) -> Task:
    task = await repo.get(task_id)
    if task is None:
        raise HTTPException(status_code=404, detail="Task not found")
    return task


@router.get(
    "/{task_id}/dependency-chain",
    response_model=ChainResponse,
    responses=NOT_FOUND,
    summary="Full ordered dependency chain of a task",
)
async def get_dependency_chain(
    task_id: str, repo: Repo, cache: Cache, settings: AppSettings
) -> ChainResponse:
    """Every task `task_id` depends on: its direct dependency first, then that
    task's dependency, and so on up to the root. A root task returns an empty,
    complete chain. Never fails on bad data (cycles) or partial data (an
    ancestor that has not arrived yet): see `complete` / `issue`."""
    response = await dependency_chain(
        task_id,
        repo,
        cache,
        max_depth=settings.chain_max_depth,
        segment=settings.chain_segment_size,
    )
    if response is None:
        raise HTTPException(status_code=404, detail="Task not found")
    return response
