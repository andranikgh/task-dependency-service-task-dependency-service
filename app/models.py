import enum
import uuid

from pydantic import BaseModel, ConfigDict, Field


class Task(BaseModel):
    id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    title: str
    parent_task_id: str | None = None


class ChainIssue(enum.StrEnum):
    MISSING_ANCESTOR = "missing_ancestor"
    CYCLE_DETECTED = "cycle_detected"
    MAX_DEPTH_EXCEEDED = "max_depth_exceeded"


class ChainResponse(BaseModel):
    """The tasks `task_id` depends on, nearest first, up to the root.

    `complete` is false when the chain could not be followed to a root;
    `issue` then says why:
    - `missing_ancestor`: a task in the chain points at a task we have not
      received (yet); the chain completes once it arrives.
    - `cycle_detected`: bad upstream data loops back on itself; the chain
      stops before repeating.
    - `max_depth_exceeded`: longer than the configured maximum depth; the
      first `CHAIN_MAX_DEPTH` dependencies are returned.
    """

    task_id: str
    chain: list[Task]
    complete: bool
    issue: ChainIssue | None = None

    model_config = ConfigDict(
        json_schema_extra={
            "examples": [
                {
                    "task_id": "deploy",
                    "chain": [
                        {"id": "build", "title": "Build", "parent_task_id": "design"},
                        {"id": "design", "title": "Design", "parent_task_id": None},
                    ],
                    "complete": True,
                    "issue": None,
                },
                {
                    "task_id": "deploy",
                    "chain": [{"id": "build", "title": "Build", "parent_task_id": "design"}],
                    "complete": False,
                    "issue": "missing_ancestor",
                },
            ]
        }
    )


class ErrorDetail(BaseModel):
    detail: str
