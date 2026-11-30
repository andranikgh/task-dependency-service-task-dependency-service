"""Performance checks.

- smoke (marker `integration`, part of `make test-int` / CI): a small seeded
  dataset with chains of 200 and the cap, run through the real app. It catches
  order-of-magnitude regressions (e.g. losing the index, or N+1 queries).
- full (marker `bench`, opt-in): 1M tasks via scripts/seed.py and the whole
  matrix via scripts/bench_suite.py.
"""

from __future__ import annotations

import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import pytest

from tests.integration.conftest import app_client

CAP = 1000


@pytest.mark.integration
async def test_bench_smoke_chain_latency(service_env: None, mongo_db: Any) -> None:
    docs: list[dict[str, Any]] = []
    for c in range(20):  # 20 chains of 201 tasks -> leaves have 200 ancestors
        docs += [
            {"id": f"s{c}-{i}", "title": f"T{i}", "parent_task_id": f"s{c}-{i - 1}" if i else None}
            for i in range(201)
        ]
    docs += [  # one chain longer than the cap
        {"id": f"cap-{i}", "title": "x", "parent_task_id": f"cap-{i - 1}" if i else None}
        for i in range(CAP + 50)
    ]
    await mongo_db["tasks"].insert_many(docs)

    async with app_client(CHAIN_CACHE_ENABLED="false") as api:  # every request hits Mongo
        await api.get("/readyz")
        latencies = []
        for r in range(100):
            t0 = time.perf_counter()
            resp = await api.get(f"/tasks/s{r % 20}-200/dependency-chain")
            latencies.append(time.perf_counter() - t0)
            assert resp.status_code == 200
            assert len(resp.json()["chain"]) == 200
        t0 = time.perf_counter()
        capped = (await api.get(f"/tasks/cap-{CAP + 49}/dependency-chain")).json()
        cap_latency = time.perf_counter() - t0

    latencies.sort()
    p95 = latencies[94]
    assert capped["issue"] == "max_depth_exceeded"
    assert len(capped["chain"]) == CAP
    # Generous budgets (shared CI runners); measured locally: ~15 ms and ~110 ms.
    assert p95 < 0.25, f"p95 {p95 * 1000:.1f} ms for 200-deep chains"
    assert cap_latency < 1.5, f"{cap_latency * 1000:.1f} ms at the depth cap"


@pytest.mark.bench
def test_bench_full_matrix(tmp_path: Path) -> None:
    """Opt-in: `pytest -m bench -s`. Needs the compose stack (make up)."""
    targets = tmp_path / "targets.json"
    out = tmp_path / "results.json"
    run = [sys.executable, "-m"]
    env = os.environ.copy()
    subprocess.run(
        [*run, "scripts.seed", "--n", "1000000", "--drop", "--targets-out", str(targets)],
        check=True,
        env=env,
    )
    subprocess.run(
        [*run, "scripts.bench_suite", "--targets", str(targets), "--out", str(out)],
        check=True,
        env=env,
    )
    assert out.exists()
