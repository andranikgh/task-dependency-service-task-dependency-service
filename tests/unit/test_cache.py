from __future__ import annotations

import asyncio
import time
from typing import Any

import pytest

from app.cache import BreakerState, CircuitBreaker, NullChainCache, RedisChainCache
from app.chain import dependency_chain
from app.models import ChainResponse, Task
from tests.fakes import InMemoryRepo


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


class FakeRedis:
    """Dict-backed; `mode` makes every call succeed, raise, or hang."""

    def __init__(self) -> None:
        self.data: dict[str, Any] = {}
        self.px: dict[str, int] = {}
        self.mode = "ok"
        self.calls = 0

    async def _maybe_fail(self) -> None:
        self.calls += 1
        if self.mode == "error":
            raise ConnectionError("redis down")
        if self.mode == "hang":
            await asyncio.sleep(3600)

    async def get(self, key: str) -> Any:
        await self._maybe_fail()
        return self.data.get(key)

    async def set(self, key: str, value: str, px: int) -> None:
        await self._maybe_fail()
        self.data[key] = value
        self.px[key] = px

    async def delete(self, *keys: str) -> None:
        await self._maybe_fail()
        for k in keys:
            self.data.pop(k, None)

    async def ping(self) -> bool:
        await self._maybe_fail()
        return True

    async def aclose(self) -> None:
        pass


def make_cache(
    fake: FakeRedis, clock: Clock | None = None, **kw: Any
) -> tuple[RedisChainCache, CircuitBreaker]:
    breaker = CircuitBreaker(failures=3, reset_s=10, clock=clock or Clock())
    opts: dict[str, Any] = {"ttl_s": 30, "jitter": 0.1, "max_depth": 1000, "op_timeout_s": 0.05}
    return RedisChainCache(fake, breaker=breaker, **(opts | kw)), breaker  # type: ignore[arg-type]


COMPLETE = ChainResponse(task_id="c", chain=[Task(id="r", title="R")], complete=True, issue=None)
INCOMPLETE = ChainResponse(task_id="c", chain=[], complete=False, issue="missing_ancestor")


# ------------------------------------------------------------------ breaker


def state(b: CircuitBreaker) -> BreakerState:
    """A call, so mypy does not narrow a time-dependent property."""
    return b.state


def test_breaker_opens_after_consecutive_failures_only() -> None:
    b = CircuitBreaker(failures=3, reset_s=10, clock=Clock())
    b.failure()
    b.failure()
    b.success()  # resets the count
    b.failure()
    b.failure()
    assert state(b) is BreakerState.CLOSED
    b.failure()
    assert state(b) is BreakerState.OPEN
    assert not b.allow()


def test_breaker_half_opens_with_a_single_probe_and_closes_on_success() -> None:
    clock = Clock()
    b = CircuitBreaker(failures=1, reset_s=10, clock=clock)
    b.failure()
    clock.now = 10
    assert state(b) is BreakerState.HALF_OPEN
    assert b.allow()
    assert not b.allow()  # only one probe in flight
    b.success()
    assert state(b) is BreakerState.CLOSED
    assert b.allow()


def test_breaker_failed_probe_reopens_for_a_full_period() -> None:
    clock = Clock()
    b = CircuitBreaker(failures=1, reset_s=10, clock=clock)
    b.failure()
    clock.now = 10
    assert b.allow()
    b.failure()
    clock.now = 19
    assert state(b) is BreakerState.OPEN
    clock.now = 20
    assert state(b) is BreakerState.HALF_OPEN


# ------------------------------------------------------------------ cache


async def test_complete_chain_round_trips_and_counts_hits_and_misses() -> None:
    cache, _ = make_cache(FakeRedis())

    assert await cache.get("c") is None
    await cache.set(COMPLETE)
    assert await cache.get("c") == COMPLETE
    assert cache.stats == {"miss": 1, "hit": 1}


async def test_incomplete_chain_is_never_cached() -> None:
    fake = FakeRedis()
    cache, _ = make_cache(fake)

    await cache.set(INCOMPLETE)

    assert fake.data == {}
    assert fake.calls == 0


async def test_ttl_has_bounded_jitter() -> None:
    fake = FakeRedis()
    cache, _ = make_cache(fake, ttl_s=30, jitter=0.1)

    ttls = {cache.ttl_ms() for _ in range(200)}

    assert min(ttls) >= 27_000
    assert max(ttls) <= 33_000
    assert len(ttls) > 50


async def test_key_includes_the_depth_cap() -> None:
    cache_a, _ = make_cache(FakeRedis(), max_depth=1000)
    cache_b, _ = make_cache(FakeRedis(), max_depth=10)

    assert cache_a.key("x") != cache_b.key("x")


async def test_invalidate_deletes_entries() -> None:
    cache, _ = make_cache(FakeRedis())
    await cache.set(COMPLETE)

    await cache.invalidate(["c"])

    assert await cache.get("c") is None


@pytest.mark.parametrize("mode", ["error", "hang"])
async def test_redis_failure_is_a_bounded_miss_never_an_exception(mode: str) -> None:
    fake = FakeRedis()
    cache, _ = make_cache(fake, op_timeout_s=0.05)
    fake.mode = mode

    started = time.perf_counter()
    assert await cache.get("c") is None
    await cache.set(COMPLETE)
    await cache.invalidate(["c"])
    elapsed = time.perf_counter() - started

    assert elapsed < 0.5  # 3 ops x 50 ms budget, not 3 x 3600 s
    assert cache.stats["error"] == 3


async def test_open_breaker_skips_redis_entirely_then_recovers() -> None:
    fake, clock = FakeRedis(), Clock()
    cache, breaker = make_cache(fake, clock)
    fake.mode = "error"
    for _ in range(3):
        await cache.get("c")
    assert state(breaker) is BreakerState.OPEN

    calls = fake.calls
    for _ in range(10):
        assert await cache.get("c") is None
    assert fake.calls == calls  # no traffic while open
    assert cache.stats["skipped"] == 10

    fake.mode = "ok"
    clock.now += 10
    await cache.set(COMPLETE)  # the half-open probe succeeds
    assert state(breaker) is BreakerState.CLOSED
    assert await cache.get("c") == COMPLETE


async def test_corrupt_entry_is_a_miss() -> None:
    fake = FakeRedis()
    cache, _ = make_cache(fake)
    fake.data[cache.key("c")] = b"{not json"

    assert await cache.get("c") is None


# ------------------------------------------------------------------ orchestration


async def test_cache_hit_does_not_touch_the_store() -> None:
    repo = InMemoryRepo()
    cache, _ = make_cache(FakeRedis())
    await cache.set(COMPLETE)

    resp = await dependency_chain("c", repo, cache, max_depth=10, segment=5)

    assert resp == COMPLETE
    assert repo.fetch_calls == 0


async def test_only_complete_results_are_stored_in_the_cache() -> None:
    repo = InMemoryRepo()
    repo.add("r")
    repo.add("c", "r")
    repo.add("orphan", "ghost")
    fake = FakeRedis()
    cache, _ = make_cache(fake)

    await dependency_chain("c", repo, cache, max_depth=10, segment=5)
    await dependency_chain("orphan", repo, cache, max_depth=10, segment=5)

    assert list(fake.data) == [cache.key("c")]


async def test_broken_cache_still_returns_the_correct_chain() -> None:
    repo = InMemoryRepo()
    repo.add("r")
    repo.add("c", "r")
    fake = FakeRedis()
    fake.mode = "error"
    cache, _ = make_cache(fake)

    resp = await dependency_chain("c", repo, cache, max_depth=10, segment=5)

    assert resp is not None
    assert [t.id for t in resp.chain] == ["r"]


async def test_null_cache_is_inert() -> None:
    cache = NullChainCache()
    await cache.set(COMPLETE)

    assert await cache.get("c") is None
    assert not await cache.ping()
