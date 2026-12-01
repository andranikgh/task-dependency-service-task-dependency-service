"""Standalone ingestion worker: `python -m app.worker`.

Runs the same consumer as the API process, so ingestion can be scaled out
(one worker per partition at most) with INGEST_ENABLED=false on the API.
Stops gracefully on SIGTERM / SIGINT.
"""

from __future__ import annotations

import asyncio
import logging
import signal

from app import mongo
from app.cache import build_cache
from app.config import Settings
from app.ingest import ConsumerState, build_consumer, run_ingestion, stop_ingestion, watch_ingestion
from app.log import configure_logging

log = logging.getLogger("app.worker")


async def main() -> None:
    settings = Settings()
    configure_logging(settings.log_level, settings.log_json)
    client = mongo.create_client(settings)
    repo = mongo.create_repository(client, settings)
    cache = build_cache(settings)  # to invalidate cached chains of ingested tasks
    consumer = build_consumer(settings, repo, on_written=cache.invalidate)
    task = asyncio.create_task(run_ingestion(consumer, repo))
    watch_ingestion(consumer, task)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    log.info("worker started")
    done, _ = await asyncio.wait(
        [task, asyncio.create_task(stop.wait())], return_when=asyncio.FIRST_COMPLETED
    )
    if task not in done:
        log.info("shutdown signal received")
    try:
        await stop_ingestion(consumer, task, settings.ingest_shutdown_timeout_s)
    finally:
        await cache.close()
        await client.close()
    log.info("worker exited", extra={"consumer": consumer.status()})
    if consumer.state is ConsumerState.FAILED:
        raise SystemExit(1)


if __name__ == "__main__":
    asyncio.run(main())
