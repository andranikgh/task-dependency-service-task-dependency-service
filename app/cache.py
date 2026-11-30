"""Chain cache with a circuit breaker. A cache must never make a request
fail or slow down beyond its timeout budget: every error is logged, counted
and turned into a cache miss.

Policy:
- complete chains and chains cut at the depth cap are cached; chains with a
  missing ancestor (may complete any moment) or a cycle are not;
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
from dataclasses import dataclass
from typing import Any, TypeVar

import redis.asyncio as redis
from redis.asyncio.retry import Retry
from redis.backoff import ExponentialBackoff

from app.config import Settings
from app.models import ChainIssue, ChainResponse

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

    def release_probe(self) -> None:
        """The call was abandoned (cancelled) before it said anything about
        Redis' health: free the half-open slot so the next call can probe."""
        self._probing = False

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


def cacheable(response: ChainResponse) -> bool:
    """Complete chains, and chains cut at the depth cap: no late arrival can
    change either (only an update to a task *in* the chain can, which the
    TTL bounds). Chains with a missing ancestor may complete at any moment,
    and cycles are bad data worth re-checking: those are never cached."""
    return response.complete or response.issue is ChainIssue.MAX_DEPTH_EXCEEDED


@dataclass(frozen=True)
class CacheLookup:
    """A cached chain (or None on a miss), plus the task's invalidation
    generation as read *together with it*. Passing the token back to `set`
    makes the write conditional: it is skipped if the task was invalidated
    in between (a concurrent ingest), so a stale chain is never written back.

    `raw` is the response body exactly as it will be sent, so a hit is
    served without parsing or re-serializing it."""

    raw: bytes | None
    token: str | None = None

    @property
    def response(self) -> ChainResponse | None:
        return None if self.raw is None else ChainResponse.model_validate_json(self.raw)


class NullChainCache:
    state = "disabled"

    def __init__(self) -> None:
        self.stats: Counter[str] = Counter()

    async def get(self, task_id: str) -> CacheLookup:
        return CacheLookup(None)

    def set(self, response: ChainResponse, body: bytes, token: str | None) -> None:
        return None

    async def invalidate(self, task_ids: Sequence[str]) -> None:
        return None

    async def ping(self) -> bool:
        return False

    async def close(self) -> None:
        return None


# Write the chain only if the task's generation is still the one read with
# the lookup ("" = no generation key existed).
_SET_IF_GENERATION = """
local current = redis.call('GET', KEYS[2])
if (current == false and ARGV[2] == '') or current == ARGV[2] then
  return redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[3])
end
return 0
"""
# Generation keys only need to outlive any in-flight request.
_GENERATION_TTL_S = 24 * 3600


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
        max_bytes: int = 1_000_000,
        max_pending_writes: int = 64,
    ) -> None:
        self._r = client
        self._ttl_s = ttl_s
        self._jitter = jitter
        self._max_depth = max_depth
        self._breaker = breaker
        self._op_timeout_s = op_timeout_s
        self._max_bytes = max_bytes
        self._max_pending = max_pending_writes
        self._pending: set[asyncio.Task[None]] = set()
        self._set_if_generation = client.register_script(_SET_IF_GENERATION)
        self.stats: Counter[str] = Counter()

    @property
    def state(self) -> str:
        return self._breaker.state.value

    @staticmethod
    def key(task_id: str) -> str:
        # The depth cap is deliberately NOT part of the key: a complete chain
        # of n ancestors is the right answer under any cap >= n, and API and
        # worker processes must agree on keys even if their caps differ.
        # Value: b"<chain length>[+]|<response JSON>" ("+" = cut at the cap).
        return f"chain:v4:{task_id}"

    @staticmethod
    def generation_key(task_id: str) -> str:
        return f"chain:gen:{task_id}"

    def ttl_ms(self) -> int:
        spread = self._ttl_s * self._jitter
        return max(1, int(1000 * random.uniform(self._ttl_s - spread, self._ttl_s + spread)))

    async def get(self, task_id: str) -> CacheLookup:
        got: list[Any] | None = await self._call(
            "get",
            lambda: self._r.mget([self.key(task_id), self.generation_key(task_id)]),
            task_id=task_id,
        )
        if got is None:  # error or breaker open: already counted
            return CacheLookup(None)
        value, generation = got
        token = "" if generation is None else _text(generation)
        if value is None:
            self.stats["miss"] += 1
            return CacheLookup(None, token)
        prefix, sep, body = _bytes(value).partition(b"|")
        capped = prefix.endswith(b"+")
        length = prefix[:-1] if capped else prefix
        if not sep or not length.isdigit() or not body.startswith(b"{"):
            self.stats["error"] += 1
            log.warning("corrupt cache entry ignored", extra={"task_id": task_id})
            return CacheLookup(None, token)
        # A complete chain is right under any cap >= its length; a chain cut
        # at the cap is right only under that same cap.
        valid = int(length) == self._max_depth if capped else int(length) <= self._max_depth
        if not valid:
            self.stats["miss"] += 1
            return CacheLookup(None, token)
        self.stats["hit"] += 1
        return CacheLookup(body, token)

    def set(self, response: ChainResponse, body: bytes, token: str | None) -> None:
        """Cache a chain (`body` = its serialized JSON) in the background: the
        response never waits for Redis, so a slow-but-up Redis does not add
        latency to misses."""
        if not cacheable(response) or token is None:
            return
        capped = "+" if response.issue is ChainIssue.MAX_DEPTH_EXCEEDED else ""
        payload = f"{len(response.chain)}{capped}|".encode() + body
        if len(payload) > self._max_bytes:
            self.stats["too_large"] += 1
            return
        if len(self._pending) >= self._max_pending:
            self.stats["write_dropped"] += 1
            return
        task = asyncio.create_task(self._write(response.task_id, payload, token))
        self._pending.add(task)
        task.add_done_callback(self._pending.discard)

    async def _write(self, task_id: str, payload: bytes, token: str) -> None:
        written = await self._call(
            "set",
            lambda: self._set_if_generation(
                keys=[self.key(task_id), self.generation_key(task_id)],
                args=[payload, token, self.ttl_ms()],
            ),
            task_id=task_id,
        )
        if written == 0:
            self.stats["stale_write_skipped"] += 1

    async def flush(self) -> None:
        """Wait for background writes (tests and shutdown)."""
        if self._pending:
            await asyncio.gather(*self._pending, return_exceptions=True)

    async def invalidate(self, task_ids: Sequence[str]) -> None:
        if not task_ids:
            return

        async def run() -> None:
            async with self._r.pipeline(transaction=False) as pipe:
                for tid in task_ids:
                    pipe.delete(self.key(tid))
                    pipe.incr(self.generation_key(tid))
                    pipe.expire(self.generation_key(tid), _GENERATION_TTL_S)
                await pipe.execute()

        await self._call("invalidate", run)

    async def ping(self) -> bool:
        try:
            async with asyncio.timeout(self._op_timeout_s):
                return bool(await self._r.ping())
        except Exception:
            return False

    async def close(self) -> None:
        await self.flush()
        await self._r.aclose()

    async def _call(self, op: str, fn: Callable[[], Awaitable[T]], **ctx: object) -> T | None:
        if not self._breaker.allow():
            self.stats["skipped"] += 1
            return None
        try:
            async with asyncio.timeout(self._op_timeout_s):
                result = await fn()
        except asyncio.CancelledError:
            self._breaker.release_probe()
            raise
        except Exception as exc:
            self._breaker.failure()
            self.stats["error"] += 1
            log.warning("cache %s failed; bypassing cache", op, extra={**ctx, "error": repr(exc)})
            return None
        self._breaker.success()
        return result


def _text(value: bytes | str) -> str:
    return value.decode() if isinstance(value, bytes) else value


def _bytes(value: bytes | str) -> bytes:
    return value if isinstance(value, bytes) else value.encode()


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
        max_bytes=settings.chain_cache_max_bytes,
    )
