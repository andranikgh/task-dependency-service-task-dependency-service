"""Hypothesis: on random task graphs (forests, with missing ancestors and
cycles), the segmented resolver equals a naive in-memory oracle."""

from __future__ import annotations

import asyncio

from hypothesis import given, settings
from hypothesis import strategies as st

from app.chain import ChainIssue, resolve
from app.models import Task
from tests.fakes import InMemoryRepo

N = 30
node_ids = [f"n{i}" for i in range(N)]


def oracle(tasks: dict[str, Task], start: str, cap: int) -> tuple[list[str], str | None]:
    path: list[str] = []
    seen = {start}
    cur = tasks[start].parent_task_id
    while cur is not None:
        if cur in seen:
            return path, "cycle_detected"
        if len(path) == cap:
            return path, "max_depth_exceeded"
        if cur not in tasks:
            return path, "missing_ancestor"
        path.append(cur)
        seen.add(cur)
        cur = tasks[cur].parent_task_id
    return path, None


graphs = st.dictionaries(
    st.sampled_from(node_ids),
    st.one_of(st.none(), st.sampled_from([*node_ids, "ghost1", "ghost2"])),
    min_size=1,
)


@settings(max_examples=500, deadline=None)
@given(
    parents=graphs,
    data=st.data(),
    cap=st.integers(1, 40),
    segment=st.integers(2, 12),
)
def test_resolve_equals_oracle(
    parents: dict[str, str | None], data: st.DataObject, cap: int, segment: int
) -> None:
    repo = InMemoryRepo()
    for tid, parent in parents.items():
        repo.add(tid, parent)
    start = data.draw(st.sampled_from(sorted(parents)))

    result = asyncio.run(resolve(repo, repo.tasks[start], max_depth=cap, segment=segment))

    expected_path, expected_issue = oracle(repo.tasks, start, cap)
    assert [t.id for t in result.chain] == expected_path
    assert (result.issue.value if result.issue else None) == expected_issue
    assert len(result.chain) <= cap
    if result.issue is None:
        assert not result.chain or result.chain[-1].parent_task_id is None
    if result.issue is ChainIssue.CYCLE_DETECTED:
        assert len({t.id for t in result.chain}) == len(result.chain)
