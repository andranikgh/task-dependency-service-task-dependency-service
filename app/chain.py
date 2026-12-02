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

from app.models import ChainIssue, ChainResponse, Task
from app.ports import ChainCache, TaskRepository

__all__ = [
    "ChainIssue",
    "ChainResult",
    "assemble",
    "dependency_chain",
    "resolve",
    "resolve_by_id",
]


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
    - missing_ancestor: the next parent is not in `known` (checked first: a
      chain that is both long and broken is reported as broken).
    - max_depth_exceeded: more than `max_depth` ancestors exist; the first
      `max_depth` are returned.
    """
    chain: list[Task] = []
    on_path = {start.id}
    next_id = start.parent_task_id
    while next_id is not None:
        if next_id in on_path:
            return ChainResult(chain, ChainIssue.CYCLE_DETECTED)
        node = known.get(next_id)
        if node is None:
            return ChainResult(chain, ChainIssue.MISSING_ANCESTOR)
        if len(chain) >= max_depth:
            return ChainResult(chain, ChainIssue.MAX_DEPTH_EXCEEDED)
        chain.append(node)
        on_path.add(node.id)
        next_id = node.parent_task_id
    return ChainResult(chain)


async def resolve(
    repo: TaskRepository,
    start: Task,
    *,
    max_depth: int,
    segment: int,
    known: dict[str, Task] | None = None,
) -> ChainResult:
    """Fetch only as many ancestors as needed, `segment` at a time.

    Each round asks the store for the first unknown ancestor plus up to
    `segment - 1` of its ancestors. Total round trips <= ceil((max_depth+1)/segment).
    `known` may hold tasks already fetched (e.g. with the start task itself).
    """
    known = dict(known or {})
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


async def resolve_by_id(
    repo: TaskRepository, task_id: str, *, max_depth: int, segment: int
) -> ChainResult | None:
    """Like `resolve`, but the first round trip fetches the task *and* its
    first segment of ancestors together (one query instead of two for every
    chain up to `segment - 1` deep). None if the task does not exist."""
    first = await repo.fetch_ancestors(task_id, limit=min(segment, max_depth + 2))
    known = {t.id: t for t in first}
    start = known.get(task_id)
    if start is None:
        return None
    return await resolve(repo, start, max_depth=max_depth, segment=segment, known=known)


async def dependency_chain(
    task_id: str,
    repo: TaskRepository,
    cache: ChainCache,
    *,
    max_depth: int,
    segment: int,
) -> bytes | None:
    """The chain as a ready-to-send JSON body, or None if the task does not
    exist. Cache first (a hit is returned byte for byte); on a miss it is
    resolved from the store, serialized once, and cached if complete."""
    lookup = await cache.get(task_id)
    if lookup.raw is not None:
        return lookup.raw
    result = await resolve_by_id(repo, task_id, max_depth=max_depth, segment=segment)
    if result is None:
        return None
    response = ChainResponse(
        task_id=task_id, chain=result.chain, complete=result.complete, issue=result.issue
    )
    body = response.model_dump_json().encode()
    cache.set(response, body, lookup.token)  # the cache decides what is cacheable
    return body
