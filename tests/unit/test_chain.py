from __future__ import annotations

import pytest

from app.chain import ChainIssue, ChainResult, assemble, resolve, resolve_by_id
from app.models import Task
from tests.fakes import InMemoryRepo


def ids(result: ChainResult) -> list[str]:
    return [t.id for t in result.chain]


def linear(repo: InMemoryRepo, n: int) -> Task:
    """t0 (root) <- t1 <- ... <- t{n}; returns t{n}."""
    for i in range(n + 1):
        repo.add(f"t{i}", f"t{i - 1}" if i else None)
    return repo.tasks[f"t{n}"]


# ------------------------------------------------------------------ assemble (pure)


def test_root_has_empty_complete_chain() -> None:
    r = assemble(Task(id="r", title="R"), {}, max_depth=10)

    assert r == ChainResult([], None)
    assert r.complete


def test_single_hop() -> None:
    root = Task(id="r", title="R")
    r = assemble(Task(id="c", title="C", parent_task_id="r"), {"r": root}, max_depth=10)

    assert ids(r) == ["r"]
    assert r.complete


def test_long_chain_is_ordered_nearest_first() -> None:
    repo = InMemoryRepo()
    leaf = linear(repo, 50)

    r = assemble(leaf, repo.tasks, max_depth=1000)

    assert ids(r) == [f"t{i}" for i in range(49, -1, -1)]
    assert r.complete


def test_missing_middle_ancestor_returns_partial_chain() -> None:
    repo = InMemoryRepo()
    leaf = linear(repo, 5)
    del repo.tasks["t2"]

    r = assemble(leaf, repo.tasks, max_depth=100)

    assert ids(r) == ["t4", "t3"]
    assert r.issue is ChainIssue.MISSING_ANCESTOR
    assert not r.complete


def test_missing_direct_parent() -> None:
    r = assemble(Task(id="c", title="C", parent_task_id="ghost"), {}, max_depth=10)

    assert r == ChainResult([], ChainIssue.MISSING_ANCESTOR)


def test_self_parent_is_a_cycle() -> None:
    s = Task(id="s", title="S", parent_task_id="s")

    r = assemble(s, {"s": s}, max_depth=10)

    assert r == ChainResult([], ChainIssue.CYCLE_DETECTED)


def test_two_cycle_stops_before_repeating() -> None:
    x = Task(id="x", title="X", parent_task_id="y")
    y = Task(id="y", title="Y", parent_task_id="x")

    r = assemble(x, {"x": x, "y": y}, max_depth=10)

    assert ids(r) == ["y"]
    assert r.issue is ChainIssue.CYCLE_DETECTED


def test_long_cycle_and_a_tail_leading_into_it() -> None:
    repo = InMemoryRepo()
    for i in range(10):
        repo.add(f"c{i}", f"c{(i + 1) % 10}")
    tail = repo.add("tail", "c0")

    r = assemble(tail, repo.tasks, max_depth=100)

    assert ids(r) == [f"c{i}" for i in range(10)]
    assert r.issue is ChainIssue.CYCLE_DETECTED


@pytest.mark.parametrize(
    ("ancestors", "cap", "expected_len", "issue"),
    [
        (9, 10, 9, None),  # cap - 1
        (10, 10, 10, None),  # exactly the cap is still complete
        (11, 10, 10, ChainIssue.MAX_DEPTH_EXCEEDED),  # cap + 1
    ],
)
def test_depth_cap_boundaries(
    ancestors: int, cap: int, expected_len: int, issue: ChainIssue | None
) -> None:
    repo = InMemoryRepo()
    leaf = linear(repo, ancestors)

    r = assemble(leaf, repo.tasks, max_depth=cap)

    assert len(r.chain) == expected_len
    assert r.issue is issue


# ------------------------------------------------------------------ resolve (segmented I/O)


@pytest.mark.parametrize("segment", [2, 3, 7, 500])
@pytest.mark.parametrize("n", [0, 1, 6, 25])
async def test_resolve_matches_assemble_for_any_segment_size(segment: int, n: int) -> None:
    repo = InMemoryRepo()
    leaf = linear(repo, n)

    r = await resolve(repo, leaf, max_depth=1000, segment=segment)

    assert r == assemble(leaf, repo.tasks, max_depth=1000)
    assert r.complete


async def test_resolve_uses_one_round_trip_when_chain_fits_a_segment() -> None:
    repo = InMemoryRepo()
    leaf = linear(repo, 40)

    await resolve(repo, leaf, max_depth=1000, segment=500)

    assert repo.fetch_calls == 1


async def test_resolve_round_trips_are_bounded_by_segments() -> None:
    repo = InMemoryRepo()
    leaf = linear(repo, 100)

    r = await resolve(repo, leaf, max_depth=1000, segment=10)

    assert len(r.chain) == 100
    assert repo.fetch_calls == 10


async def test_resolve_never_fetches_far_beyond_the_cap() -> None:
    repo = InMemoryRepo()
    leaf = linear(repo, 10_000)

    r = await resolve(repo, leaf, max_depth=30, segment=500)

    assert len(r.chain) == 30
    assert r.issue is ChainIssue.MAX_DEPTH_EXCEEDED
    assert repo.fetch_calls == 1


async def test_resolve_reports_missing_ancestor_after_a_partial_segment() -> None:
    repo = InMemoryRepo()
    leaf = linear(repo, 20)
    del repo.tasks["t5"]

    r = await resolve(repo, leaf, max_depth=1000, segment=4)

    assert ids(r) == [f"t{i}" for i in range(19, 5, -1)]
    assert r.issue is ChainIssue.MISSING_ANCESTOR


async def test_resolve_terminates_on_cycles() -> None:
    repo = InMemoryRepo()
    repo.add("a", "b")
    repo.add("b", "c")
    repo.add("c", "a")
    leaf = repo.add("leaf", "a")

    r = await resolve(repo, leaf, max_depth=1000, segment=2)

    assert ids(r) == ["a", "b", "c"]
    assert r.issue is ChainIssue.CYCLE_DETECTED


async def test_resolve_terminates_even_if_the_store_breaks_its_contract() -> None:
    class Liar(InMemoryRepo):
        async def fetch_ancestors(self, first_id: str, *, limit: int) -> list[Task]:
            return [Task(id="unrelated", title="?")]  # never returns `first_id`

    r = await resolve(Liar(), Task(id="c", title="C", parent_task_id="p"), max_depth=10, segment=5)

    assert r.issue is ChainIssue.MISSING_ANCESTOR


def test_missing_ancestor_at_the_cap_is_reported_as_missing_not_too_deep() -> None:
    repo = InMemoryRepo()
    repo.add("a", "ghost")
    repo.add("b", "a")
    leaf = repo.add("c", "b")

    r = assemble(leaf, repo.tasks, max_depth=2)

    assert ids(r) == ["b", "a"]
    assert r.issue is ChainIssue.MISSING_ANCESTOR


async def test_resolve_by_id_fetches_task_and_ancestors_in_one_round_trip() -> None:
    repo = InMemoryRepo()
    linear(repo, 40)

    r = await resolve_by_id(repo, "t40", max_depth=1000, segment=500)

    assert r is not None
    assert len(r.chain) == 40
    assert repo.fetch_calls == 1


async def test_resolve_by_id_unknown_task_is_none() -> None:
    assert await resolve_by_id(InMemoryRepo(), "nope", max_depth=10, segment=5) is None


@pytest.mark.parametrize("segment", [2, 3, 7, 500])
@pytest.mark.parametrize(("n", "cap"), [(0, 5), (5, 5), (6, 5), (30, 1000)])
async def test_resolve_by_id_equals_resolve(segment: int, n: int, cap: int) -> None:
    repo = InMemoryRepo()
    leaf = linear(repo, n)

    by_id = await resolve_by_id(repo, leaf.id, max_depth=cap, segment=segment)

    assert by_id == assemble(leaf, repo.tasks, max_depth=cap)


class RecordingRepo(InMemoryRepo):
    """Records the `limit` of every fetch: the fetch budget is a cost
    property (over-fetching wastes work, under-fetching costs round trips)."""

    def __init__(self) -> None:
        super().__init__()
        self.limits: list[int] = []

    async def fetch_ancestors(self, first_id: str, *, limit: int) -> list[Task]:
        self.limits.append(limit)
        return await super().fetch_ancestors(first_id, limit=limit)


async def test_fetch_budget_is_exactly_cap_plus_one_beyond_the_known_chain() -> None:
    repo = RecordingRepo()
    leaf = linear(repo, 100)

    r = await resolve(repo, leaf, max_depth=30, segment=500)

    assert len(r.chain) == 30
    assert repo.limits == [31]  # 30 ancestors + 1 to detect "exceeded"


async def test_resolve_by_id_first_fetch_covers_task_plus_cap_plus_one() -> None:
    repo = RecordingRepo()
    linear(repo, 100)

    r = await resolve_by_id(repo, "t100", max_depth=30, segment=500)

    assert r is not None
    assert r.issue is ChainIssue.MAX_DEPTH_EXCEEDED
    assert repo.limits == [32]  # the task itself + 30 ancestors + 1
    assert repo.fetch_calls == 1


async def test_fetch_budget_shrinks_as_the_chain_grows_towards_the_cap() -> None:
    repo = RecordingRepo()
    leaf = linear(repo, 100)

    r = await resolve(repo, leaf, max_depth=30, segment=10)

    assert len(r.chain) == 30
    assert r.issue is ChainIssue.MAX_DEPTH_EXCEEDED
    assert repo.limits == [10, 10, 10, 1]  # the last round fetches only the +1 probe
