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
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass, field
from typing import Any

import httpx


def percentile(sorted_xs: list[float], p: float) -> float:
    if not sorted_xs:
        return float("nan")
    k = min(len(sorted_xs) - 1, max(0, round(p / 100 * len(sorted_xs) + 0.5) - 1))
    return sorted_xs[k]


@dataclass
class Sample:
    latencies_ms: list[float] = field(default_factory=list)
    errors: int = 0
    sizes: list[int] = field(default_factory=list)
    lengths: list[int] = field(default_factory=list)


async def _warm(url: str, ids: list[str], concurrency: int, n: int) -> None:
    sem = asyncio.Semaphore(concurrency)
    async with httpx.AsyncClient(base_url=url, timeout=30) as client:

        async def prime(i: str) -> None:
            async with sem:
                await client.get(f"/tasks/{i}/dependency-chain")

        await asyncio.gather(*(prime(i) for i in ids[:n]))


async def _drive(url: str, ids: list[str], concurrency: int, requests: int) -> Sample:
    limits = httpx.Limits(max_connections=concurrency, max_keepalive_connections=concurrency)
    sample = Sample()
    source = itertools.cycle(ids)
    remaining = requests
    async with httpx.AsyncClient(base_url=url, limits=limits, timeout=30) as client:

        async def worker() -> None:
            nonlocal remaining
            while remaining > 0:
                remaining -= 1
                task_id = next(source)
                t0 = time.perf_counter()
                try:
                    resp = await client.get(f"/tasks/{task_id}/dependency-chain")
                    ok = resp.status_code == 200
                except httpx.HTTPError:
                    ok, resp = False, None
                sample.latencies_ms.append((time.perf_counter() - t0) * 1000)
                if not ok or resp is None:
                    sample.errors += 1
                elif len(sample.lengths) < 50:  # parse only a sample: the client
                    sample.sizes.append(len(resp.content))  # must not be the bottleneck
                    sample.lengths.append(len(resp.json()["chain"]))

        await asyncio.gather(*(worker() for _ in range(concurrency)))
    return sample


def _drive_in_process(args: tuple[str, list[str], int, int]) -> Sample:
    return asyncio.run(_drive(*args))


async def run(
    url: str,
    ids: list[str],
    *,
    concurrency: int,
    requests: int,
    warm: bool,
    label: str = "",
    procs: int = 1,
) -> dict[str, Any]:
    """`procs` > 1 splits the load over several client processes: one Python
    client process saturates its CPU long before the API does."""
    if warm:
        await _warm(url, ids, concurrency, requests)
    procs = max(1, min(procs, concurrency, requests))
    shares = [
        (
            url,
            ids[k::procs] or ids,
            concurrency // procs,
            requests // procs + (k < requests % procs),
        )
        for k in range(procs)
    ]
    started = time.perf_counter()
    if procs == 1:
        samples = [await _drive(*shares[0])]
    else:
        loop = asyncio.get_running_loop()
        with ProcessPoolExecutor(procs) as pool:
            samples = list(
                await asyncio.gather(
                    *(loop.run_in_executor(pool, _drive_in_process, s) for s in shares)
                )
            )
    elapsed = time.perf_counter() - started

    xs = sorted(x for smp in samples for x in smp.latencies_ms)
    errors = sum(smp.errors for smp in samples)
    sizes = [x for smp in samples for x in smp.sizes]
    lengths = [x for smp in samples for x in smp.lengths]
    return {
        "label": label,
        "requests": requests,
        "concurrency": concurrency,
        "client_procs": procs,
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
    ap.add_argument("--procs", type=int, default=4, help="client processes")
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
            procs=args.procs,
        )
    )
    print(json.dumps(result))


if __name__ == "__main__":
    main()
