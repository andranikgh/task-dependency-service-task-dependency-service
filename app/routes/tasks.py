from fastapi import APIRouter, HTTPException

from app.deps import Repo
from app.models import Task

router = APIRouter(prefix="/tasks", tags=["tasks"])


@router.get("/{task_id}", response_model=Task)
async def get_task(task_id: str, repo: Repo) -> Task:
    task = await repo.get(task_id)
    if task is None:
        raise HTTPException(status_code=404, detail="Task not found")
    return task
