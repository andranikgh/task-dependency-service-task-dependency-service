from fastapi import APIRouter, HTTPException

from app.db import tasks_collection
from app.models import Task

router = APIRouter(prefix="/tasks", tags=["tasks"])


@router.get("/{task_id}", response_model=Task)
async def get_task(task_id: str):
    doc = await tasks_collection.find_one({"id": task_id})
    if not doc:
        raise HTTPException(status_code=404, detail="Task not found")
    return Task(**doc)
