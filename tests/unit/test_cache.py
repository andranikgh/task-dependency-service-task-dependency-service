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
    """Dict-backed stand-in for the few Redis calls the cache makes; `mode`
    makes every call succeed, raise, or hang."""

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

    async def mget(self, keys: list[str]) -> list[Any]:
        await self._maybe_fail()
        return [self.data.get(k) for k in keys]

    def register_script(self, _source: str) -> Any:
        async def set_if_generation(keys: list[str], args: list[Any]) -> Any:
            await self._maybe_fail()
            current = self.data.get(keys[1])
            current = None if current is None else str(current)
            if (current is None and args[1] == "") or current == args[1]:
                self.data[keys[0]] = args[0]
                self.px[keys[0]] = args[2]
                return True
            return 0

        return set_if_generation

    def pipeline(self, transaction: bool = False) -> Any:
        fake = self
        ops: list[tuple[str, str]] = []

        class Pipe:
            async def __aenter__(self) -> Pipe:
                return self

            async def __aexit__(self, *exc: object) -> None:
                return None

            def delete(self, key: str) -> None:
                ops.append(("del", key))

            def incr(self, key: str) -> None:
                ops.append(("incr", key))

            def expire(self, key: str, _ttl: int) -> None:
                pass

            async def execute(self) -> None:
                await fake._maybe_fail()
                for op, key in ops:
                    if op == "del":
                        fake.data.pop(key, None)
                    else:
                        fake.data[key] = str(int(fake.data.get(key, 0)) + 1)  # Redis: bytes

        return Pipe()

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


def body(response: ChainResponse) -> bytes:
    return response.model_dump_json().encode()


async def put(cache: RedisChainCache, response: ChainResponse) -> None:
    """Cache `response` the way a request does: lookup, then conditional set."""
    lookup = await cache.get(response.task_id)
    cache.set(response, body(response), lookup.token)
    await cache.flush()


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

    await put(cache, COMPLETE)  # one miss
    assert (await cache.get("c")).response == COMPLETE

    assert cache.stats == {"miss": 1, "hit": 1}


async def test_incomplete_chain_is_never_cached() -> None:
    fake = FakeRedis()
    cache, _ = make_cache(fake)

    await put(cache, INCOMPLETE)

    assert cache.key("c") not in fake.data


async def test_ttl_has_bounded_jitter() -> None:
    cache, _ = make_cache(FakeRedis(), ttl_s=30, jitter=0.1)

    ttls = {cache.ttl_ms() for _ in range(200)}

    assert min(ttls) >= 27_000
    assert max(ttls) <= 33_000
    assert len(ttls) > 50


async def test_key_does_not_depend_on_the_cap_but_longer_chains_are_misses() -> None:
    """API and worker must agree on keys even with different caps; a chain
    cached under a larger cap is a miss under a smaller one."""
    fake = FakeRedis()
    big, _ = make_cache(fake, max_depth=1000)
    small, _ = make_cache(fake, max_depth=0)
    await put(big, COMPLETE)

    assert big.key("c") == small.key("c")
    assert (await small.get("c")).response is None
    assert (await big.get("c")).response == COMPLETE


async def test_invalidate_deletes_entries() -> None:
    cache, _ = make_cache(FakeRedis())
    await put(cache, COMPLETE)

    await cache.invalidate(["c"])

    assert (await cache.get("c")).response is None


async def test_a_stale_chain_is_not_written_back_after_a_concurrent_invalidation() -> None:
    """Request reads (miss) -> ingest invalidates the task -> request caches
    what it read. That write must be skipped, or the old chain would be
    served for a whole TTL."""
    fake = FakeRedis()
    cache, _ = make_cache(fake)
    lookup = await cache.get("c")  # the request's miss, before reading Mongo
    await cache.invalidate(["c"])  # concurrent ingest of task c

    cache.set(COMPLETE, body(COMPLETE), lookup.token)  # the request caches its (stale) read
    await cache.flush()

    assert cache.key("c") not in fake.data
    assert cache.stats["stale_write_skipped"] == 1
    await put(cache, COMPLETE)  # a fresh read after the invalidation is cached
    assert (await cache.get("c")).response == COMPLETE


async def test_cache_writes_do_not_block_the_caller() -> None:
    fake = FakeRedis()
    cache, _ = make_cache(fake, op_timeout_s=5)
    lookup = await cache.get("c")
    fake.mode = "hang"

    started = time.perf_counter()
    cache.set(COMPLETE, body(COMPLETE), lookup.token)
    assert time.perf_counter() - started < 0.01
    for task in list(cache._pending):
        task.cancel()


async def test_background_writes_are_bounded() -> None:
    fake = FakeRedis()
    cache, _ = make_cache(fake, op_timeout_s=5, max_pending_writes=2)
    fake.mode = "hang"
    for _ in range(5):
        cache.set(COMPLETE, body(COMPLETE), "")

    assert len(cache._pending) == 2
    assert cache.stats["write_dropped"] == 3
    for task in list(cache._pending):
        task.cancel()


async def test_oversized_responses_are_served_but_not_cached() -> None:
    fake = FakeRedis()
    cache, _ = make_cache(fake, max_bytes=10)

    await put(cache, COMPLETE)

    assert cache.key("c") not in fake.data
    assert cache.stats["too_large"] == 1


@pytest.mark.parametrize("mode", ["error", "hang"])
async def test_redis_failure_is_a_bounded_miss_never_an_exception(mode: str) -> None:
    fake = FakeRedis()
    cache, _ = make_cache(fake, op_timeout_s=0.05)
    fake.mode = mode

    started = time.perf_counter()
    assert (await cache.get("c")).response is None
    await cache.invalidate(["c"])
    elapsed = time.perf_counter() - started

    assert elapsed < 1.0  # 2 ops x 50 ms budget (+ CI slack), not 2 x 3600 s
    assert cache.stats["error"] == 2
    assert "miss" not in cache.stats  # an error is not also counted as a miss


async def test_open_breaker_skips_redis_entirely_then_recovers() -> None:
    fake, clock = FakeRedis(), Clock()
    cache, breaker = make_cache(fake, clock)
    fake.mode = "error"
    for _ in range(3):
        await cache.get("c")
    assert state(breaker) is BreakerState.OPEN

    calls = fake.calls
    for _ in range(10):
        assert (await cache.get("c")).response is None
    assert fake.calls == calls  # no traffic while open
    assert cache.stats["skipped"] == 10

    fake.mode = "ok"
    clock.now += 10
    await put(cache, COMPLETE)  # the half-open probe (the lookup) succeeds
    assert state(breaker) is BreakerState.CLOSED
    assert (await cache.get("c")).response == COMPLETE


async def test_corrupt_entry_is_a_miss() -> None:
    fake = FakeRedis()
    cache, _ = make_cache(fake)
    fake.data[cache.key("c")] = b"{not json"  # no length prefix

    assert (await cache.get("c")).response is None


# ------------------------------------------------------------------ orchestration


async def test_cache_hit_does_not_touch_the_store() -> None:
    repo = InMemoryRepo()
    cache, _ = make_cache(FakeRedis())
    await put(cache, COMPLETE)

    raw = await dependency_chain("c", repo, cache, max_depth=10, segment=5)

    assert raw == body(COMPLETE)  # served byte for byte, never re-serialized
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
    await cache.flush()

    assert [k for k in fake.data if k.startswith("chain:v4:")] == [cache.key("c")]


async def test_broken_cache_still_returns_the_correct_chain() -> None:
    repo = InMemoryRepo()
    repo.add("r")
    repo.add("c", "r")
    fake = FakeRedis()
    fake.mode = "error"
    cache, _ = make_cache(fake)

    raw = await dependency_chain("c", repo, cache, max_depth=10, segment=5)

    assert raw is not None
    assert [t.id for t in ChainResponse.model_validate_json(raw).chain] == ["r"]


async def test_null_cache_is_inert() -> None:
    cache = NullChainCache()
    cache.set(COMPLETE, body(COMPLETE), "")

    assert (await cache.get("c")).response is None
    assert not await cache.ping()


async def test_cancelled_half_open_probe_does_not_wedge_the_breaker() -> None:
    """A probe cancelled mid-flight (client disconnect, outer timeout) must
    not leave the breaker refusing every future call."""
    fake, clock = FakeRedis(), Clock()
    cache, breaker = make_cache(fake, clock, op_timeout_s=5)
    fake.mode = "error"
    for _ in range(3):
        await cache.get("c")
    clock.now += 10  # half-open: the next call is the probe
    fake.mode = "hang"
    probe = asyncio.create_task(cache.get("c"))
    await asyncio.sleep(0.01)
    probe.cancel()
    with pytest.raises(asyncio.CancelledError):
        await probe

    fake.mode = "ok"
    clock.now += 10
    await put(cache, COMPLETE)

    assert state(breaker) is BreakerState.CLOSED
    assert (await cache.get("c")).response == COMPLETE


@pytest.mark.parametrize("value", [b"{not json", b"12|garbage", b"x|{}", b"7{}"])
async def test_any_malformed_entry_is_counted_as_an_error_and_missed(value: bytes) -> None:
    fake = FakeRedis()
    cache, _ = make_cache(fake)
    fake.data[cache.key("c")] = value

    assert (await cache.get("c")).raw is None
    assert cache.stats == {"error": 1}


async def test_chain_longer_than_the_cap_counts_exactly_one_miss() -> None:
    fake = FakeRedis()
    big, _ = make_cache(fake, max_depth=1000)
    small, _ = make_cache(fake, max_depth=0)
    await put(big, COMPLETE)

    await small.get("c")

    assert small.stats == {"miss": 1}


def test_build_cache_derives_a_hard_deadline_from_the_redis_timeouts() -> None:
    from app.cache import build_cache
    from app.config import Settings

    cache = build_cache(
        Settings(
            _env_file=None,
            redis_retries=2,
            redis_socket_timeout_s=0.3,
            redis_connect_timeout_s=0.1,
        )
    )

    assert isinstance(cache, RedisChainCache)
    assert cache._op_timeout_s == pytest.approx(3 * (0.3 + 0.1))
    assert isinstance(
        build_cache(Settings(_env_file=None, chain_cache_enabled=False)), NullChainCache
    )


CAPPED = ChainResponse(
    task_id="c",
    chain=[Task(id="r", title="R", parent_task_id="x")],
    complete=False,
    issue="max_depth_exceeded",
)


async def test_a_chain_cut_at_the_cap_is_cached_and_valid_only_under_that_cap() -> None:
    fake = FakeRedis()
    cap1, _ = make_cache(fake, max_depth=1)
    cap5, _ = make_cache(fake, max_depth=5)
    await put(cap1, CAPPED)

    assert (await cap1.get("c")).response == CAPPED
    assert (await cap5.get("c")).raw is None  # a larger cap would return more


@pytest.mark.parametrize("issue", ["missing_ancestor", "cycle_detected"])
async def test_chains_that_may_still_change_are_never_cached(issue: str) -> None:
    fake = FakeRedis()
    cache, _ = make_cache(fake)

    await put(cache, ChainResponse(task_id="c", chain=[], complete=False, issue=issue))

    assert cache.key("c") not in fake.data
