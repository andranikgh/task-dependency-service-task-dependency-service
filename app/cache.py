"""Chain cache with a circuit breaker. A cache must never make a request
fail or slow down beyond its timeout budget: every error is logged, counted
and turned into a cache miss.

Policy:
- only complete chains are cached (an incomplete one may complete any moment);
- TTL with jitter; ingesting task X deletes X's entry;
- staleness bound: an ancestor's change reaches cached descendants within the
  TTL (+ jitter).
"""

from __future__ import annotations

import asyncio
import enum
import logging
import random
import time
from collections import Counter
from collections.abc import Awaitable, Callable, Sequence
from typing import TypeVar

import redis.asyncio as redis
from redis.asyncio.retry import Retry
from redis.backoff import ExponentialBackoff

from app.config import Settings
from app.models import ChainResponse

log = logging.getLogger(__name__)
T = TypeVar("T")


class BreakerState(enum.StrEnum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


class CircuitBreaker:
    """Opens after `failures` consecutive errors; after `reset_s` lets one
    probe through (half-open); a success closes it, a failure re-opens it."""

    def __init__(
        self, failures: int, reset_s: float, clock: Callable[[], float] = time.monotonic
    ) -> None:
        self._threshold = failures
        self._reset_s = reset_s
        self._clock = clock
        self._consecutive = 0
        self._opened_at: float | None = None
        self._probing = False

    @property
    def state(self) -> BreakerState:
        if self._opened_at is None:
            return BreakerState.CLOSED
        if self._clock() - self._opened_at >= self._reset_s:
            return BreakerState.HALF_OPEN
        return BreakerState.OPEN

    def allow(self) -> bool:
        state = self.state
        if state is BreakerState.CLOSED:
            return True
        if state is BreakerState.HALF_OPEN and not self._probing:
            self._probing = True  # exactly one probe at a time
            return True
        return False

    def success(self) -> None:
        if self._opened_at is not None:
            log.info("cache circuit closed")
        self._consecutive = 0
        self._opened_at = None
        self._probing = False

    def failure(self) -> None:
        self._consecutive += 1
        self._probing = False
        if self._opened_at is not None or self._consecutive >= self._threshold:
            if self._opened_at is None:
                log.warning("cache circuit opened", extra={"failures": self._consecutive})
            self._opened_at = self._clock()


class NullChainCache:
    state = "disabled"

    def __init__(self) -> None:
        self.stats: Counter[str] = Counter()

    async def get(self, task_id: str) -> ChainResponse | None:
        return None

    async def set(self, response: ChainResponse) -> None:
        return None

    async def invalidate(self, task_ids: Sequence[str]) -> None:
        return None

    async def ping(self) -> bool:
        return False

    async def close(self) -> None:
        return None


class RedisChainCache:
    def __init__(
        self,
        client: redis.Redis,
        *,
        ttl_s: float,
        jitter: float,
        max_depth: int,
        breaker: CircuitBreaker,
        op_timeout_s: float,
    ) -> None:
        self._r = client
        self._ttl_s = ttl_s
        self._jitter = jitter
        # The cap is part of the key: a chain cached as "complete" under a
        # larger cap must not be served after the cap is lowered.
        self._prefix = f"chain:v1:{max_depth}:"
        self._breaker = breaker
        self._op_timeout_s = op_timeout_s
        self.stats: Counter[str] = Counter()

    @property
    def state(self) -> str:
        return self._breaker.state.value

    def key(self, task_id: str) -> str:
        return self._prefix + task_id

    def ttl_ms(self) -> int:
        spread = self._ttl_s * self._jitter
        return max(1, int(1000 * random.uniform(self._ttl_s - spread, self._ttl_s + spread)))

    async def get(self, task_id: str) -> ChainResponse | None:
        raw: bytes | str | None = await self._call(
            "get", lambda: self._r.get(self.key(task_id)), task_id=task_id
        )
        if raw is None:
            if self._breaker.state is BreakerState.CLOSED:
                self.stats["miss"] += 1
            return None
        try:
            resp = ChainResponse.model_validate_json(raw)
        except ValueError:
            self.stats["error"] += 1
            log.warning("corrupt cache entry ignored", extra={"task_id": task_id})
            return None
        self.stats["hit"] += 1
        return resp

    async def set(self, response: ChainResponse) -> None:
        if not response.complete:
            return  # incomplete chains may complete at any moment: never cached
        await self._call(
            "set",
            lambda: self._r.set(
                self.key(response.task_id), response.model_dump_json(), px=self.ttl_ms()
            ),
            task_id=response.task_id,
        )

    async def invalidate(self, task_ids: Sequence[str]) -> None:
        if task_ids:
            await self._call("invalidate", lambda: self._r.delete(*map(self.key, task_ids)))

    async def ping(self) -> bool:
        try:
            async with asyncio.timeout(self._op_timeout_s):
                return bool(await self._r.ping())
        except Exception:
            return False

    async def close(self) -> None:
        await self._r.aclose()

    async def _call(self, op: str, fn: Callable[[], Awaitable[T]], **ctx: object) -> T | None:
        if not self._breaker.allow():
            self.stats["skipped"] += 1
            return None
        try:
            async with asyncio.timeout(self._op_timeout_s):
                result = await fn()
        except Exception as exc:
            self._breaker.failure()
            self.stats["error"] += 1
            log.warning("cache %s failed; bypassing cache", op, extra={**ctx, "error": repr(exc)})
            return None
        self._breaker.success()
        return result


def build_cache(settings: Settings) -> RedisChainCache | NullChainCache:
    if not settings.chain_cache_enabled:
        return NullChainCache()
    client = redis.from_url(
        settings.redis_url,
        socket_timeout=settings.redis_socket_timeout_s,
        socket_connect_timeout=settings.redis_connect_timeout_s,
        retry=Retry(ExponentialBackoff(cap=0.05, base=0.01), retries=settings.redis_retries),
    )
    return RedisChainCache(
        client,
        ttl_s=settings.chain_cache_ttl_s,
        jitter=settings.chain_cache_ttl_jitter,
        max_depth=settings.chain_max_depth,
        breaker=CircuitBreaker(settings.cache_breaker_failures, settings.cache_breaker_reset_s),
        # Hard cap per operation, whatever the client's retry/timeout config does.
        op_timeout_s=(settings.redis_retries + 1)
        * (settings.redis_socket_timeout_s + settings.redis_connect_timeout_s),
    )
