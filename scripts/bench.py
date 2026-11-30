"""Async load generator for GET /tasks/{id}/dependency-chain.

  python -m scripts.bench --url http://localhost:8010 --targets bench_targets.json \\
      --bucket d100 --concurrency 16 --requests 2000 [--warm] [--flush-redis URL]

--warm      request every target once before measuring (cache hits)
--flush-redis  empty the cache first (cold cache: first request per id misses)
Reports p50/p95/p99/max latency, RPS, error rate and response size.
"""

from __future__ import annotations

import argparse
import asyncio
import itertools
import json
import statistics
import time
from typing import Any

import httpx


def percentile(sorted_xs: list[float], p: float) -> float:
    if not sorted_xs:
        return float("nan")
    k = min(len(sorted_xs) - 1, max(0, round(p / 100 * len(sorted_xs) + 0.5) - 1))
    return sorted_xs[k]


async def run(
    url: str,
    ids: list[str],
    *,
    concurrency: int,
    requests: int,
    warm: bool,
    label: str = "",
) -> dict[str, Any]:
    limits = httpx.Limits(max_connections=concurrency, max_keepalive_connections=concurrency)
    async with httpx.AsyncClient(base_url=url, limits=limits, timeout=30) as client:
        if warm:
            sem = asyncio.Semaphore(concurrency)

            async def prime(i: str) -> None:
                async with sem:
                    await client.get(f"/tasks/{i}/dependency-chain")

            await asyncio.gather(*(prime(i) for i in ids[:requests]))

        source = itertools.cycle(ids)
        latencies: list[float] = []
        errors = 0
        sizes: list[int] = []
        lengths: list[int] = []
        lock = asyncio.Lock()
        remaining = requests

        async def worker() -> None:
            nonlocal remaining, errors
            while True:
                async with lock:
                    if remaining == 0:
                        return
                    remaining -= 1
                    task_id = next(source)
                t0 = time.perf_counter()
                try:
                    resp = await client.get(f"/tasks/{task_id}/dependency-chain")
                    ok = resp.status_code == 200
                except httpx.HTTPError:
                    ok, resp = False, None
                latencies.append((time.perf_counter() - t0) * 1000)
                if ok and resp is not None:
                    sizes.append(len(resp.content))
                    lengths.append(len(resp.json()["chain"]))
                else:
                    errors += 1

        started = time.perf_counter()
        await asyncio.gather(*(worker() for _ in range(concurrency)))
        elapsed = time.perf_counter() - started

    xs = sorted(latencies)
    return {
        "label": label,
        "requests": requests,
        "concurrency": concurrency,
        "p50_ms": round(percentile(xs, 50), 2),
        "p95_ms": round(percentile(xs, 95), 2),
        "p99_ms": round(percentile(xs, 99), 2),
        "max_ms": round(xs[-1], 2) if xs else None,
        "rps": round(requests / elapsed, 1),
        "error_rate": round(errors / requests, 4),
        "chain_len": round(statistics.mean(lengths), 1) if lengths else 0,
        "resp_kb": round(statistics.mean(sizes) / 1024, 1) if sizes else 0,
    }


def main() -> None:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("--url", default="http://localhost:8000")
    ap.add_argument("--targets", default="bench_targets.json")
    ap.add_argument("--bucket", required=True)
    ap.add_argument("--concurrency", type=int, default=16)
    ap.add_argument("--requests", type=int, default=2000)
    ap.add_argument("--warm", action="store_true")
    ap.add_argument("--flush-redis", default=None)
    args = ap.parse_args()

    with open(args.targets) as fh:
        ids = json.load(fh)[args.bucket]
    if args.flush_redis:
        import redis

        redis.Redis.from_url(args.flush_redis).flushdb()
    result = asyncio.run(
        run(
            args.url,
            ids,
            concurrency=args.concurrency,
            requests=args.requests,
            warm=args.warm,
            label=args.bucket,
        )
    )
    print(json.dumps(result))


if __name__ == "__main__":
    main()
