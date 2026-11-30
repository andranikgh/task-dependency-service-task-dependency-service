import uuid
from typing import Optional

from pydantic import BaseModel, Field


class Task(BaseModel):
    id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    title: str
    parent_task_id: Optional[str] = None
