from typing import Any

from fastapi import APIRouter, HTTPException

from app.chain import resolve
from app.deps import AppSettings, Repo
from app.models import ChainResponse, ErrorDetail, Task

router = APIRouter(prefix="/tasks", tags=["tasks"])

NOT_FOUND: dict[int | str, dict[str, Any]] = {
    404: {"model": ErrorDetail, "description": "No task with this id"}
}


@router.get("/{task_id}", response_model=Task)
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
async def get_dependency_chain(task_id: str, repo: Repo, settings: AppSettings) -> ChainResponse:
    """Every task `task_id` depends on: its direct dependency first, then that
    task's dependency, and so on up to the root. A root task returns an empty,
    complete chain. Never fails on bad data (cycles) or partial data (an
    ancestor that has not arrived yet): see `complete` / `issue`."""
    task = await repo.get(task_id)
    if task is None:
        raise HTTPException(status_code=404, detail="Task not found")
    result = await resolve(
        repo, task, max_depth=settings.chain_max_depth, segment=settings.chain_segment_size
    )
    return ChainResponse(
        task_id=task_id,
        chain=result.chain,
        complete=result.complete,
        issue=result.issue,
    )
