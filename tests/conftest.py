from __future__ import annotations

import os
from collections.abc import AsyncIterator, Iterator

import pytest

from tests.containers import KafkaContainer, MongoContainer, RedisContainer


@pytest.fixture(scope="session", autouse=True)
def _ignore_developer_env_file() -> Iterator[None]:
    """A developer's .env (e.g. a copy of .env.example) must not change what
    the in-process tests exercise: settings come from the test's own env only."""
    from app.config import Settings

    old = Settings.model_config.get("env_file")
    Settings.model_config["env_file"] = None
    yield
    Settings.model_config["env_file"] = old


@pytest.fixture(scope="session")
def mongo_url() -> Iterator[str]:
    with MongoContainer() as c:
        c.wait_ready()
        yield c.url()


@pytest.fixture(scope="session")
def redis_container() -> Iterator[RedisContainer]:
    with RedisContainer() as c:
        c.wait_ready()
        yield c


@pytest.fixture(scope="session")
def redis_url(redis_container: RedisContainer) -> str:
    return redis_container.url()


@pytest.fixture(scope="session")
def kafka_container() -> Iterator[KafkaContainer]:
    with KafkaContainer() as c:
        c.wait_ready()
        yield c


@pytest.fixture(scope="session")
def kafka_bootstrap(kafka_container: KafkaContainer) -> str:
    return kafka_container.bootstrap()


@pytest.fixture(scope="session")
def service_env(mongo_url: str, redis_url: str) -> Iterator[None]:
    """Point the service at the test containers. Kafka ingestion stays off
    here; the ingestion tests turn it on explicitly."""
    old = dict(os.environ)
    os.environ.update(
        MONGODB_URL=mongo_url,
        REDIS_URL=redis_url,
        INGEST_ENABLED="false",
    )
    yield
    os.environ.clear()
    os.environ.update(old)


@pytest.fixture
async def mongo_db(mongo_url: str) -> AsyncIterator[object]:
    """A raw handle on taskdb, emptied before each test."""
    from pymongo import AsyncMongoClient

    client: AsyncMongoClient[dict[str, object]] = AsyncMongoClient(mongo_url)
    db = client["taskdb"]
    await db["tasks"].delete_many({})
    yield db
    await client.close()
