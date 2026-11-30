from __future__ import annotations

import asyncio
import logging
import random
from collections.abc import Awaitable, Callable
from typing import Any, TypeVar

T = TypeVar("T")
log = logging.getLogger(__name__)


def backoff_delay(attempt: int, base_s: float, max_s: float) -> float:
    """Exponential backoff with full jitter (attempt starts at 1)."""
    return random.uniform(0, min(max_s, base_s * 2 ** (attempt - 1)))


async def retry(
    fn: Callable[[], Awaitable[T]],
    *,
    attempts: int,
    base_s: float,
    max_s: float,
    what: str,
    context: dict[str, Any] | None = None,
) -> T:
    """Run `fn`, retrying any exception up to `attempts` times in total.
    The last error is re-raised; nothing is ever silently swallowed."""
    for attempt in range(1, attempts + 1):
        try:
            return await fn()
        except Exception as exc:
            if attempt == attempts:
                raise
            delay = backoff_delay(attempt, base_s, max_s)
            log.warning(
                "%s failed, retrying",
                what,
                extra={
                    **(context or {}),
                    "attempt": attempt,
                    "retry_in_s": round(delay, 3),
                    "error": repr(exc),
                },
            )
            await asyncio.sleep(delay)
    raise AssertionError("unreachable")
