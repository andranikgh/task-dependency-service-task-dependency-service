"""Run the whole benchmark matrix against a seeded database and print a
markdown table (plus raw JSON). Starts its own API processes.

  python -m scripts.seed --n 1000000 --shape mixed --db taskdb_bench --drop
  python -m scripts.bench_suite --targets bench_targets.json

Uses Redis logical DB 1 and its own Kafka topic, so a dev stack on the same
infrastructure is not disturbed.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import platform
import subprocess
import sys
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

import httpx

from scripts.bench import run
from scripts.produce_events import encode, publish, random_tree


@contextmanager
def api(port: int, **env: str) -> Iterator[tuple[str, int]]:
    full = os.environ | {"LOG_LEVEL": "WARNING", "INGEST_ENABLED": "false"} | env
    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "uvicorn",
            "app.main:app",
            "--port",
            str(port),
            "--log-level",
            "warning",
        ],
        env=full,
    )
    url = f"http://127.0.0.1:{port}"
    try:
        deadline = time.monotonic() + 30
        while True:
            try:
                if httpx.get(f"{url}/readyz", timeout=1).status_code == 200:
                    break
            except httpx.HTTPError:
                pass
            if time.monotonic() > deadline:
                raise RuntimeError(f"API on {port} did not become ready")
            time.sleep(0.2)
        yield url, proc.pid
    finally:
        proc.terminate()
        proc.wait(timeout=30)


def rss_mb(pid: int) -> float | None:
    """Resident memory (VmRSS) of the API process, read from /proc by pid."""
    try:
        with open(f"/proc/{pid}/status") as fh:
            for line in fh:
                if line.startswith("VmRSS"):
                    return round(int(line.split()[1]) / 1024, 1)
    except OSError:
        pass
    return None


async def ingest_while_reading(
    url: str, ids: list[str], bootstrap: str, topic: str, db_url: str, db: str, n: int
) -> dict[str, Any]:
    from pymongo import AsyncMongoClient

    prefix = f"ing{uuid.uuid4().hex[:6]}"
    events = random_tree(prefix, n, depth=10, seed=1)
    mc: AsyncMongoClient[dict[str, Any]] = AsyncMongoClient(db_url)
    col = mc[db]["tasks"]

    async def ingest() -> float:
        started = time.perf_counter()
        await publish(bootstrap, topic, encode(events))
        # Polling is right here: completion is only observable in the store.
        while await col.count_documents({"id": {"$regex": f"^{prefix}-"}}) < n:  # noqa: ASYNC110
            await asyncio.sleep(0.2)
        return time.perf_counter() - started

    ingest_task = asyncio.create_task(ingest())
    reads = await run(
        url, ids, concurrency=16, requests=4000, warm=False, label="d100 during ingest", procs=4
    )
    took = await ingest_task
    await mc.close()
    return {
        "reads": reads,
        "ingested": n,
        "ingest_s": round(took, 1),
        "events_per_s": round(n / took),
    }


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--targets", default="bench_targets.json")
    ap.add_argument("--db", default="taskdb_bench")
    ap.add_argument(
        "--mongodb-url", default=os.environ.get("MONGODB_URL", "mongodb://localhost:27017")
    )
    ap.add_argument("--redis-url", default="redis://localhost:6379/1")
    ap.add_argument("--kafka", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    ap.add_argument("--requests", type=int, default=2000)
    ap.add_argument("--concurrency", type=int, default=16)
    ap.add_argument("--procs", type=int, default=4, help="load-generator processes")
    ap.add_argument("--ingest-n", type=int, default=100_000)
    ap.add_argument("--out", default="bench_results.json")
    args = ap.parse_args()

    with open(args.targets) as fh:
        targets: dict[str, list[str]] = json.load(fh)
    base = {"MONGODB_URL": args.mongodb_url, "MONGODB_DB": args.db, "REDIS_URL": args.redis_url}
    rows: list[dict[str, Any]] = []
    c, n = args.concurrency, args.requests
    import redis

    flush = redis.Redis.from_url(args.redis_url).flushdb

    buckets = [b for b in ("wide", "d10", "d100", "d999") if b in targets]
    probes = [b for b in targets if b.startswith("probe-")]

    with api(8012, CHAIN_CACHE_ENABLED="false", **base) as (url, pid):
        for b in buckets + probes:
            rows.append(
                asyncio.run(
                    run(
                        url,
                        targets[b],
                        concurrency=c,
                        requests=n,
                        warm=False,
                        label=f"{b} | redis-off",
                        procs=args.procs,
                    )
                )
            )
        rss_off = rss_mb(pid)

    with api(8011, **base) as (url, pid):
        for b in buckets:
            flush()
            distinct = min(n, len(targets[b]))
            rows.append(
                asyncio.run(
                    run(
                        url,
                        targets[b],
                        concurrency=c,
                        requests=distinct,
                        warm=False,
                        label=f"{b} | cold cache",
                        procs=args.procs,
                    )
                )
            )
            rows.append(
                asyncio.run(
                    run(
                        url,
                        targets[b],
                        concurrency=c,
                        requests=n,
                        warm=True,
                        label=f"{b} | warm cache",
                        procs=args.procs,
                    )
                )
            )
        for b in probes:
            rows.append(
                asyncio.run(
                    run(
                        url,
                        targets[b],
                        concurrency=c,
                        requests=n,
                        warm=True,
                        label=f"{b} | warm cache",
                        procs=args.procs,
                    )
                )
            )
        rss_on = rss_mb(pid)

    topic = f"bench.events.{uuid.uuid4().hex[:6]}"

    async def make_topic() -> None:
        from aiokafka.admin import AIOKafkaAdminClient, NewTopic

        admin = AIOKafkaAdminClient(bootstrap_servers=args.kafka)
        await admin.start()
        try:
            await admin.create_topics([NewTopic(topic, num_partitions=6, replication_factor=1)])
        finally:
            await admin.close()

    asyncio.run(make_topic())
    flush()
    with api(
        8013,
        INGEST_ENABLED="true",
        KAFKA_BOOTSTRAP_SERVERS=args.kafka,
        KAFKA_TOPIC=topic,
        KAFKA_DLQ_TOPIC=f"{topic}.dlq",
        KAFKA_GROUP_ID=f"bench-{uuid.uuid4().hex[:6]}",
        **base,
    ) as (url, pid):
        ing = asyncio.run(
            ingest_while_reading(
                url, targets["d100"], args.kafka, topic, args.mongodb_url, args.db, args.ingest_n
            )
        )
    rows.append(ing["reads"])

    meta = {
        "machine": f"{platform.machine()}, {os.cpu_count()} cpu, {platform.platform(terse=True)}",
        "python": platform.python_version(),
        "rss_mb": {"cache_off": rss_off, "cache_on": rss_on},
        "ingest": {k: v for k, v in ing.items() if k != "reads"},
    }
    with open(args.out, "w") as fh:
        json.dump({"meta": meta, "rows": rows}, fh, indent=1)

    print(f"\n{json.dumps(meta)}\n")
    cols = ["label", "requests", "concurrency", "chain_len", "resp_kb"]
    cols += ["p50_ms", "p95_ms", "p99_ms", "max_ms", "rps", "error_rate"]
    print("| " + " | ".join(cols) + " |")
    print("|" + "---|" * len(cols))
    for r in rows:
        print("| " + " | ".join(str(r[k]) for k in cols) + " |")


if __name__ == "__main__":
    main()
