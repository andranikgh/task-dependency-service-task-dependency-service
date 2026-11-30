"""Publish task events to Kafka (keyed by task id).

Examples:
  python -m scripts.produce_events one --id t1 --title "Design" [--parent t0] [--version 3]
  python -m scripts.produce_events file events.json
  python -m scripts.produce_events raw 'not json'              # a poison message
  python -m scripts.produce_events scenario chain --n 5
  python -m scripts.produce_events scenario out-of-order --n 5
  python -m scripts.produce_events scenario replay --n 5 --times 3
  python -m scripts.produce_events scenario cycle
  python -m scripts.produce_events scenario random-tree --n 1000 --depth 8 --seed 42

Every scenario prints the events it sent, and the ids worth querying.
Ids get a --prefix (default: a fresh random one) so repeated demos do not
collide. Connection settings come from the same env/.env as the service.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import random
import sys
import uuid
from collections.abc import Sequence
from typing import Any

Event = dict[str, Any]


# ---------------------------------------------------------------- scenarios (pure)


def chain(prefix: str, n: int) -> list[Event]:
    """root <- 1 <- 2 ... <- n-1, in dependency order (parent first)."""
    return [
        {
            "id": f"{prefix}-{i}",
            "title": f"Step {i}",
            "parent_task_id": f"{prefix}-{i - 1}" if i else None,
        }
        for i in range(n)
    ]


def out_of_order(prefix: str, n: int, seed: int) -> list[Event]:
    """The chain shuffled, with the deepest task guaranteed to arrive first
    (a child before its parent)."""
    events = chain(prefix, n)
    leaf = events[-1]
    rest = events[:-1]
    random.Random(seed).shuffle(rest)
    return [leaf, *rest]


def replay(prefix: str, n: int, times: int) -> list[Event]:
    """Every chain event delivered `times` times (as retries/replays do)."""
    return [e for e in chain(prefix, n) for _ in range(times)]


def cycle(prefix: str) -> list[Event]:
    """Bad data: a 3-cycle a -> b -> c -> a, a self-parent, and a task hanging
    below the cycle."""
    a, b, c = (f"{prefix}-{x}" for x in "abc")
    return [
        {"id": a, "title": "A", "parent_task_id": c},
        {"id": b, "title": "B", "parent_task_id": a},
        {"id": c, "title": "C", "parent_task_id": b},
        {"id": f"{prefix}-self", "title": "Self", "parent_task_id": f"{prefix}-self"},
        {"id": f"{prefix}-below", "title": "Below cycle", "parent_task_id": a},
    ]


def random_tree(prefix: str, n: int, depth: int, seed: int) -> list[Event]:
    """A random forest of n tasks, no deeper than `depth`, emitted shuffled."""
    rng = random.Random(seed)
    events: list[Event] = []
    depth_of: list[int] = []
    for i in range(n):
        candidates = [j for j in range(i) if depth_of[j] < depth - 1]
        parent = rng.choice(candidates) if candidates and rng.random() > 0.05 else None
        events.append(
            {
                "id": f"{prefix}-{i}",
                "title": f"Task {i}",
                "parent_task_id": None if parent is None else f"{prefix}-{parent}",
            }
        )
        depth_of.append(0 if parent is None else depth_of[parent] + 1)
    rng.shuffle(events)
    return events


def scenario(name: str, *, prefix: str, n: int, times: int, depth: int, seed: int) -> list[Event]:
    if name == "chain":
        return chain(prefix, n)
    if name == "out-of-order":
        return out_of_order(prefix, n, seed)
    if name == "replay":
        return replay(prefix, n, times)
    if name == "cycle":
        return cycle(prefix)
    if name == "random-tree":
        return random_tree(prefix, n, depth, seed)
    raise ValueError(f"unknown scenario {name!r}")


# ---------------------------------------------------------------- publishing


async def publish(
    bootstrap: str, topic: str, messages: Sequence[tuple[bytes | None, bytes]]
) -> None:
    from aiokafka import AIOKafkaProducer

    producer = AIOKafkaProducer(bootstrap_servers=bootstrap, acks="all", enable_idempotence=True)
    await producer.start()
    try:
        for key, value in messages:
            await producer.send(topic, value=value, key=key)
        await producer.flush()
    finally:
        await producer.stop()


def encode(events: Sequence[Event]) -> list[tuple[bytes | None, bytes]]:
    return [(str(e["id"]).encode(), json.dumps(e).encode()) for e in events]


def main(argv: Sequence[str] | None = None) -> int:
    from app.config import Settings

    settings = Settings()
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("--bootstrap", default=settings.kafka_bootstrap_servers)
    ap.add_argument("--topic", default=settings.kafka_topic)
    ap.add_argument("--dry-run", action="store_true", help="print the events, do not send")
    sub = ap.add_subparsers(dest="cmd", required=True)

    one = sub.add_parser("one", help="a single event")
    one.add_argument("--id", required=True)
    one.add_argument("--title", required=True)
    one.add_argument("--parent", default=None)
    one.add_argument("--version", type=int, default=None, help="optional event version")

    f = sub.add_parser("file", help="a JSON file holding a list of events")
    f.add_argument("path")

    raw = sub.add_parser("raw", help="an arbitrary (possibly invalid) message body")
    raw.add_argument("body")
    raw.add_argument("--key", default=None)

    sc = sub.add_parser("scenario", help="a named demo scenario")
    sc.add_argument("name", choices=["chain", "out-of-order", "replay", "cycle", "random-tree"])
    sc.add_argument("--prefix", default=None)
    sc.add_argument("--n", type=int, default=5)
    sc.add_argument("--times", type=int, default=3)
    sc.add_argument("--depth", type=int, default=6)
    sc.add_argument("--seed", type=int, default=42)

    args = ap.parse_args(argv)
    messages: list[tuple[bytes | None, bytes]]
    if args.cmd == "one":
        events = [{"id": args.id, "title": args.title, "parent_task_id": args.parent}]
        if args.version is not None:
            events[0]["version"] = args.version
        messages = encode(events)
    elif args.cmd == "file":
        with open(args.path) as fh:
            events = json.load(fh)
        messages = encode(events)
    elif args.cmd == "raw":
        events = []
        messages = [(args.key.encode() if args.key else None, args.body.encode())]
    else:
        prefix = args.prefix or f"{args.name}-{uuid.uuid4().hex[:6]}"
        events = scenario(
            args.name, prefix=prefix, n=args.n, times=args.times, depth=args.depth, seed=args.seed
        )
        messages = encode(events)

    for _, value in messages:
        print(value.decode())
    if not args.dry_run:
        asyncio.run(publish(args.bootstrap, args.topic, messages))
        print(
            f"sent {len(messages)} message(s) to {args.topic} @ {args.bootstrap}", file=sys.stderr
        )
    if args.cmd == "scenario" and events:
        deepest = max((e["id"] for e in events), key=lambda i: (len(i), i))
        print(f"try: curl localhost:8000/tasks/{deepest}/dependency-chain", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
