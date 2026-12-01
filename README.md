# Task Dependency Service

A backend service for a project-management tool. Tasks arrive as events on
Kafka. Each task may depend on one other task, and the service answers **"what
has to be done before this task, in order, up to the root?"**

- **Domain:** a task has an `id`, a `title` and an optional `parent_task_id`
  (the task it depends on). A task without one is a root. The data forms a
  tree, but the service survives bad data (cycles) and partial data (a parent
  that has not arrived yet).
- **Stack:** Python 3.11+ · FastAPI · aiokafka · MongoDB (PyMongo async API) · Redis.

## Your Task

The work to do is described in **`TASK.md`** as a product ticket — read it first.

## 5-minute demo

Prerequisites: Docker (with Compose v2), Python ≥ 3.11, `make`.

```bash
# 1. Infrastructure: Kafka (KRaft), MongoDB, Redis. Waits until topics exist.
make up                      # = docker compose up -d --wait && docker compose wait kafka-init

# 2. Install and run the service (it also consumes tasks.events in-process)
make install                 # creates .venv, installs with the dev extras
.venv/bin/uvicorn app.main:app --port 8000
```

In a second terminal:

```bash
# 3. A chain of 5 tasks, delivered OUT OF ORDER (the deepest task first)
.venv/bin/python -m scripts.produce_events scenario out-of-order --n 5 --prefix demo

# 4. The full dependency chain of the deepest task: nearest first, root last
curl -s localhost:8000/tasks/demo-4/dependency-chain | python3 -m json.tool
#   {"task_id": "demo-4",
#    "chain": [{"id": "demo-3", ...}, {"id": "demo-2", ...}, {"id": "demo-1", ...},
#              {"id": "demo-0", "title": "Step 0", "parent_task_id": null}],
#    "complete": true, "issue": null}

# 5. Replay every event 3 times: nothing is duplicated, the answer is identical
.venv/bin/python -m scripts.produce_events scenario replay --n 5 --times 3 --prefix demo
curl -s localhost:8000/tasks/demo-4/dependency-chain | python3 -m json.tool

# 6. Edge cases
curl -s localhost:8000/tasks/demo-0/dependency-chain      # a root  -> "chain": []
curl -s -i localhost:8000/tasks/nope/dependency-chain     # unknown -> 404 {"detail": "Task not found"}
.venv/bin/python -m scripts.produce_events scenario cycle --prefix bad
curl -s localhost:8000/tasks/bad-below/dependency-chain   # bad data -> "issue": "cycle_detected"
.venv/bin/python -m scripts.produce_events raw 'not json' # poison -> dead-letter topic, ingestion continues
curl -s localhost:8000/readyz | python3 -m json.tool      # per-dependency status
```

To see a chain grow while its tasks arrive, send the deepest task alone with
`produce_events one --id x-2 --title X2 --parent x-1`. Its chain is
`"complete": false, "issue": "missing_ancestor"` until `x-1` and `x-0` arrive.

**Everything in containers instead:** `docker compose --profile app up -d --build`
starts the API on port 8000 as well (see [Deployment](#deployment)).

## API

| Method and path | Purpose |
|---|---|
| `GET /tasks/{task_id}` | One task. |
| `GET /tasks/{task_id}/dependency-chain` | The ordered dependency chain (below). |
| `GET /healthz` | Liveness: always 200 while the process serves. |
| `GET /readyz` | Readiness: 200 when MongoDB is reachable and the unique index exists, otherwise 503. Reports `mongo`, `indexes`, `redis`, `cache_circuit`, `cache_stats` and `kafka_consumer` (`state`, `last_error`, `seconds_since_last_commit`). |
| `GET /docs` | OpenAPI / Swagger UI, with examples. |

`GET /tasks/{task_id}/dependency-chain` returns:

```json
200 {"task_id": "c",
     "chain": [{"id": "b", "title": "B", "parent_task_id": "a"},
               {"id": "a", "title": "A", "parent_task_id": null}],
     "complete": true,
     "issue": null}
```

- The chain is ordered **nearest dependency first, root last**. A root returns
  `"chain": []` with `"complete": true`.
- When the chain cannot be followed to a root, the response is still a 200,
  with `"complete": false` and `issue` set to one of:
  - `missing_ancestor`: a dependency has not arrived yet; the chain completes once it does.
  - `cycle_detected`: bad upstream data loops back on itself; the chain stops before repeating.
  - `max_depth_exceeded`: longer than `CHAIN_MAX_DEPTH`; the first `CHAIN_MAX_DEPTH` dependencies are returned.
- An unknown task gives `404 {"detail": "Task not found"}`.
- When MongoDB is unavailable the response is `503 {"detail": "Task store temporarily unavailable"}`
  with a `Retry-After` header, within `MONGO_TIMEOUT_MS`. A chain already
  in the cache is still served during a MongoDB outage.
- Ids containing `/` are supported on this endpoint.

## Producing events

Events are JSON on `tasks.events`, keyed by task id (so updates to one task stay ordered):

```json
{"id": "<string>", "title": "<string>", "parent_task_id": "<string or null>", "version": <int, optional>}
```

- **Unknown fields** are ignored. A blank `parent_task_id` (`""` or whitespace) means "no dependency".
- **`version`** (optional, an integer ≥ 0, e.g. an upstream revision or an updated-at timestamp in ms): an event never overwrites a stored task with an equal or higher version. A replay of an *old* event therefore cannot revert a newer one, in any order and across batches, consumers and restarts. Events without a version are applied in arrival order (last write wins).
- **Size bounds:** `id` and `parent_task_id` up to 512 characters, `title` up to 2,000. Larger events go to the DLQ with the reason. These bounds limit memory and response size.
- Malformed messages go to `tasks.events.dlq`, with `x-error` and
  `x-source-{topic,partition,offset}` headers, and ingestion continues.

`scripts/produce_events.py` is the demo producer:

```bash
python -m scripts.produce_events one --id t1 --title "Design" [--parent t0] [--version 3]
python -m scripts.produce_events file events.json          # a JSON list of events
python -m scripts.produce_events raw '<any body>'          # e.g. a poison message
python -m scripts.produce_events scenario {chain|out-of-order|replay|cycle|random-tree} \
    [--n 5] [--times 3] [--depth 6] [--seed 42] [--prefix demo]
python -m scripts.produce_events --dry-run scenario out-of-order   # print only
```

## Configuration

Settings come from the environment, or from a `.env` file in the working
directory. Invalid values fail at startup with the field name.
[`.env.example`](.env.example) is a complete, consistent example on an
alternate port set. `docker compose` reads the same `.env`.

| Variable | Default | Meaning |
|---|---|---|
| `MONGODB_URL` / `MONGODB_DB` / `MONGODB_COLLECTION` | `mongodb://localhost:27017` / `taskdb` / `tasks` | Task store |
| `MONGO_TIMEOUT_MS` | `2000` | Hard cap per MongoDB operation (then 503) |
| `REDIS_URL` | `redis://localhost:6379` | Chain cache |
| `CHAIN_CACHE_ENABLED` / `CHAIN_CACHE_TTL_S` | `true` / `30` | Cache on/off; TTL (±10% jitter) = staleness bound for ancestor changes |
| `KAFKA_BOOTSTRAP_SERVERS` / `KAFKA_TOPIC` / `KAFKA_DLQ_TOPIC` / `KAFKA_GROUP_ID` | `localhost:9092` / `tasks.events` / `tasks.events.dlq` / `task-dependency-service` | Stream |
| `INGEST_ENABLED` | `true` | Consume inside the API process (set `false` when running workers) |
| `CHAIN_MAX_DEPTH` | `1000` | Longest chain returned before `max_depth_exceeded` |
| `CHAIN_SEGMENT_SIZE` | `500` | Ancestors fetched per MongoDB round trip |
| `LOG_LEVEL` / `LOG_JSON` | `INFO` / `true` | Structured JSON logs (task_id, topic, partition, offset) |
| `MONGO_HOST_PORT` / `REDIS_HOST_PORT` / `KAFKA_HOST_PORT` / `API_HOST_PORT` | `27017` / `6379` / `9092` / `8000` | Host ports published by compose |

The full list, with bounds, is in [`app/config.py`](app/config.py).

## Deployment

- **Image:** `docker build -t task-dependency-service .` produces a multi-stage
  build that runs as a non-root user, with dependencies pinned by `constraints.txt`.
- **Scaling ingestion:** run `python -m app.worker` processes in the same
  consumer group, one per partition at most (`tasks.events` has 6), and
  set `INGEST_ENABLED=false` on the API:
  `API_INGEST_ENABLED=false docker compose --profile app --profile workers up -d --scale worker=3`
- **The API is stateless:** run as many replicas as needed behind a load balancer.
- **Shutdown:** on SIGTERM the API drains in-flight requests (at most 5 s,
  `--timeout-graceful-shutdown`), then the in-flight batch finishes and commits
  within `INGEST_SHUTDOWN_TIMEOUT_S` (8 s): 13 s, inside the compose stop grace period (15 s).
- **Logs:** one JSON object per line (`LOG_JSON=true`), uvicorn's startup and
  access lines included (access lines carry `method`, `path`, `status`, `client`).

## Development

```bash
make install     # .venv with dev extras
make lint type   # ruff + mypy --strict
make test        # unit + property tests (no Docker), about 5 s
make test-int    # integration, e2e, failure injection, worker kill -9, bench smoke (Docker), about 1 min
make cov         # everything with branch coverage
python -m scripts.seed --n 1000000 --drop && python -m scripts.bench_suite --targets bench_targets.json   # full benchmark
```

`app/db.py` exports `mongo_client`, `db`, `tasks_collection` and
`redis_client`, created lazily on first use, for code that imports them. The
service itself uses lifespan-managed clients (`app/main.py`).
