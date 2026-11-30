# Task Dependency Service

A backend service for a project management tool. Users create tasks, and tasks can depend on other tasks.

## Domain

- A **task** has an `id`, `title`, and an optional `parent_task_id`.
- A task with no `parent_task_id` is a root task.
- A task can have many children (tasks that depend on it).
- Tasks are created by publishing events to the Kafka topic `tasks.events`.

## Stack

- **Python 3.11** + **FastAPI**
- **Kafka** for task events
- **MongoDB** for persistence
- **Redis** for caching

## Getting Started

```bash
docker compose up -d
pip install -e .
uvicorn app.main:app --reload
```

The service will be available at http://localhost:8000.
Swagger UI at http://localhost:8000/docs.

## What's Here

A minimal but working scaffold: the app boots, connects to its datastores, and
serves one read endpoint out of the box. The clients are wired and the example
route shows the expected shape — the actual feature is yours to build on top.

- `app/main.py` — FastAPI app entrypoint; starts and serves immediately.
- `app/models.py` — the `Task` Pydantic model (`id`, `title`, `parent_task_id`).
- `app/db.py` — MongoDB and Redis clients, already configured and ready to use.
- `app/routes/tasks.py` — one working endpoint, `GET /tasks/{task_id}`, that reads a single task from MongoDB by its id.
- `docker-compose.yml` — local Kafka, MongoDB, and Redis.

## Your Task

The work to do is described in **`TASK.md`** as a product ticket — read it first.

## Connection Details

| Service  | Host                  | Port  |
|----------|-----------------------|-------|
| Kafka    | localhost             | 9092  |
| MongoDB  | mongodb://localhost   | 27017 |
| Redis    | redis://localhost     | 6379  |

Database: `taskdb`, Collection: `tasks`.

## Producing a Test Event

Write a script to publish events to `tasks.events`. Each message is a JSON-encoded object with the following shape:

```json
{
  "id": "<uuid>",
  "title": "<string>",
  "parent_task_id": "<uuid or null>"
}
```
