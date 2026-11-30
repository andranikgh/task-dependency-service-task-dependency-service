"""Dependency-chain resolution.

`assemble` is pure: it orders the chain by walking parent pointers from the
start task and detects cycles, missing ancestors and the depth cap. It never
trusts the order in which the store returned ancestors.

`resolve` drives the I/O: it fetches ancestors in bounded segments (one
round trip per `segment` ancestors) until the chain is complete, provably
broken, or longer than `max_depth`.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field

from app.models import ChainIssue, Task
from app.ports import TaskRepository

__all__ = ["ChainIssue", "ChainResult", "assemble", "resolve"]


@dataclass(frozen=True)
class ChainResult:
    chain: list[Task] = field(default_factory=list)
    issue: ChainIssue | None = None

    @property
    def complete(self) -> bool:
        return self.issue is None


def assemble(start: Task, known: Mapping[str, Task], max_depth: int) -> ChainResult:
    """Walk from `start` to its root through `known`.

    - complete: the walk reached a task with no parent (a root start gives []).
    - cycle_detected: the next parent was already on the path (including the
      start itself); the chain stops before repeating.
    - max_depth_exceeded: more than `max_depth` ancestors exist; the first
      `max_depth` are returned.
    - missing_ancestor: the next parent is not in `known`.
    """
    chain: list[Task] = []
    on_path = {start.id}
    next_id = start.parent_task_id
    while next_id is not None:
        if next_id in on_path:
            return ChainResult(chain, ChainIssue.CYCLE_DETECTED)
        if len(chain) >= max_depth:
            return ChainResult(chain, ChainIssue.MAX_DEPTH_EXCEEDED)
        node = known.get(next_id)
        if node is None:
            return ChainResult(chain, ChainIssue.MISSING_ANCESTOR)
        chain.append(node)
        on_path.add(node.id)
        next_id = node.parent_task_id
    return ChainResult(chain)


async def resolve(
    repo: TaskRepository, start: Task, *, max_depth: int, segment: int
) -> ChainResult:
    """Fetch only as many ancestors as needed, `segment` at a time.

    Each round asks the store for the first unknown ancestor plus up to
    `segment - 1` of its ancestors. Total round trips <= ceil((max_depth+1)/segment).
    """
    known: dict[str, Task] = {}
    asked: set[str] = set()
    while True:
        result = assemble(start, known, max_depth)
        if result.issue is not ChainIssue.MISSING_ANCESTOR:
            return result
        frontier = result.chain[-1].parent_task_id if result.chain else start.parent_task_id
        if frontier is None or frontier in asked:  # a store that ignores the contract
            return result
        asked.add(frontier)
        # +1 so a chain longer than the cap is detected, not silently truncated.
        budget = max_depth - len(result.chain) + 1
        fetched = await repo.fetch_ancestors(frontier, limit=min(segment, budget))
        if not fetched:
            return result  # the frontier task genuinely does not exist (yet)
        known.update((t.id, t) for t in fetched)
