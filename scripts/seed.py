"""Seed a task collection for benchmarks, deterministically and in bulk.

  python -m scripts.seed --n 1000000 --shape mixed --db taskdb_bench --drop

Shapes (remaining tasks after the fixed probe chains):
  wide   random trees of <= 200 tasks, depth <= 10 (typical projects)
  deep   chains of 1000 tasks (worst-case dependency depth)
  mixed  70% wide + 30% deep

Probe chains are always added: probe-d{L} for L in 10, 100, 1000, 1001, 5000,
whose leaf `probe-d{L}-{L}` has exactly L ancestors.

Writes a targets file for scripts.bench: distinct task ids per depth bucket.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import random
import time
from collections.abc import Iterator
from typing import Any

from app import mongo
from app.config import Settings

PROBE_DEPTHS = (10, 100, 1000, 1001, 5000)
CHAIN_LEN = 1000
TREE_SIZE = 200
TREE_DEPTH = 10


def doc(task_id: str, parent: str | None) -> dict[str, Any]:
    return {"id": task_id, "title": f"Task {task_id}", "parent_task_id": parent}


def probes() -> Iterator[dict[str, Any]]:
    for depth in PROBE_DEPTHS:
        for i in range(depth + 1):
            yield doc(f"probe-d{depth}-{i}", f"probe-d{depth}-{i - 1}" if i else None)


def chains(count: int) -> Iterator[dict[str, Any]]:
    for c in range(count):
        for i in range(CHAIN_LEN):
            yield doc(f"chain{c}-{i}", f"chain{c}-{i - 1}" if i else None)


def trees(n: int, rng: random.Random) -> Iterator[dict[str, Any]]:
    depth: list[int] = []
    for i in range(n):
        local = i % TREE_SIZE
        if local == 0:
            depth = [0]
            yield doc(f"w{i}", None)
            continue
        base = i - local
        while True:
            p = rng.randrange(local)
            if depth[p] < TREE_DEPTH:
                break
        depth.append(depth[p] + 1)
        yield doc(f"w{i}", f"w{base + p}")


def plan(n: int, shape: str) -> tuple[int, int]:
    """(wide tasks, deep chains) for the requested shape and total."""
    remaining = max(0, n - sum(d + 1 for d in PROBE_DEPTHS))
    if shape == "wide":
        return remaining, 0
    if shape == "deep":
        return 0, remaining // CHAIN_LEN
    deep_chains = int(remaining * 0.3) // CHAIN_LEN
    return remaining - deep_chains * CHAIN_LEN, deep_chains


def targets(wide: int, deep_chains: int, rng: random.Random) -> dict[str, list[str]]:
    t: dict[str, list[str]] = {f"probe-d{d}": [f"probe-d{d}-{d}"] for d in PROBE_DEPTHS}
    if deep_chains:
        for depth in (10, 100, 999):
            t[f"d{depth}"] = [f"chain{c}-{depth}" for c in range(deep_chains)]
    if wide:
        t["wide"] = [f"w{rng.randrange(wide)}" for _ in range(5000)]
    return t


def write_targets(path: str, data: dict[str, list[str]]) -> None:
    with open(path, "w") as fh:
        json.dump(data, fh)


async def seed(args: argparse.Namespace) -> None:
    s = Settings(mongodb_db=args.db)
    client = mongo.create_client(s, operation_timeout=False)
    col = mongo.tasks_collection(client, s)
    if args.drop:
        await col.drop()
    rng = random.Random(args.seed)
    wide, deep_chains = plan(args.n, args.shape)

    def all_docs() -> Iterator[dict[str, Any]]:
        yield from probes()
        yield from chains(deep_chains)
        yield from trees(wide, rng)

    started = time.perf_counter()
    batch: list[dict[str, Any]] = []
    total = 0
    for d in all_docs():
        batch.append(d)
        if len(batch) == 20_000:
            await col.insert_many(batch, ordered=False)
            total += len(batch)
            batch = []
    if batch:
        await col.insert_many(batch, ordered=False)
        total += len(batch)
    inserted = time.perf_counter() - started
    await mongo.create_repository(client, s).ensure_indexes()
    indexed = time.perf_counter() - started - inserted
    stats = await col.database.command("collstats", col.name)
    await asyncio.to_thread(write_targets, args.targets_out, targets(wide, deep_chains, rng))
    print(
        json.dumps(
            {
                "db": args.db,
                "tasks": total,
                "shape": args.shape,
                "wide_tasks": wide,
                "deep_chains": deep_chains,
                "insert_s": round(inserted, 1),
                "index_s": round(indexed, 1),
                "data_mb": round(stats["size"] / 2**20, 1),
                "index_mb": round(stats["totalIndexSize"] / 2**20, 1),
                "targets": args.targets_out,
            }
        )
    )
    await client.close()


def main() -> None:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("--n", type=int, default=1_000_000)
    ap.add_argument("--shape", choices=["wide", "deep", "mixed"], default="mixed")
    ap.add_argument("--db", default="taskdb_bench")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--drop", action="store_true")
    ap.add_argument("--targets-out", default="bench_targets.json")
    asyncio.run(seed(ap.parse_args()))


if __name__ == "__main__":
    main()
