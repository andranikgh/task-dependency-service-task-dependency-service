from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """All runtime configuration. Every field can be set through the
    environment (or .env) using its upper-case name."""

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # MongoDB: explicit timeouts so an outage fails fast instead of hanging.
    # mongo_timeout_ms is the driver's client-side operation timeout (CSOT):
    # a hard cap on each operation *including* server selection, connection
    # set-up and retries. The others bound the individual steps.
    mongodb_url: str = "mongodb://localhost:27017"
    mongodb_db: str = "taskdb"
    mongodb_collection: str = "tasks"
    mongo_timeout_ms: int = Field(default=2000, gt=0)
    mongo_server_selection_timeout_ms: int = 2000
    mongo_connect_timeout_ms: int = 2000
    mongo_socket_timeout_ms: int = 5000

    # Redis: a cache only, so it gets short timeouts.
    redis_url: str = "redis://localhost:6379"
    redis_socket_timeout_s: float = 0.1
    redis_connect_timeout_s: float = 0.1
    redis_retries: int = Field(default=1, ge=0, le=3)

    # Chain cache. Staleness bound for ancestor changes: ttl * (1 + jitter).
    chain_cache_enabled: bool = True
    chain_cache_ttl_s: float = Field(default=30.0, gt=0)
    chain_cache_ttl_jitter: float = Field(default=0.1, ge=0, lt=1)
    cache_breaker_failures: int = Field(default=5, ge=1)
    cache_breaker_reset_s: float = Field(default=10.0, gt=0)

    # Sent as Retry-After with 503 responses when MongoDB is unavailable.
    store_retry_after_s: int = 5

    # Kafka / ingestion
    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_topic: str = "tasks.events"
    kafka_dlq_topic: str = "tasks.events.dlq"
    kafka_group_id: str = "task-dependency-service"
    # Lower than the client default (5 min) so a topic created after start-up
    # is picked up quickly.
    kafka_metadata_max_age_ms: int = 30_000
    # Run the consumer inside the API process. Set false when scaling ingestion
    # out with `python -m app.worker`.
    ingest_enabled: bool = True
    ingest_batch_max_records: int = 500
    ingest_poll_timeout_ms: int = 1000
    ingest_write_attempts: int = 5
    ingest_retry_base_s: float = 0.2
    ingest_retry_max_s: float = 5.0

    # Dependency chain: ancestors beyond the cap are reported as
    # issue=max_depth_exceeded. Segment = ancestors fetched per round trip
    # (measured: segmented $graphLookup stays linear, ~80 us per node).
    chain_max_depth: int = Field(default=1000, ge=1)
    chain_segment_size: int = Field(default=500, ge=2, le=5000)

    log_level: str = "INFO"
    log_json: bool = True


@lru_cache
def get_settings() -> Settings:
    return Settings()


def __getattr__(name: str) -> Settings:
    # Backwards compatibility: `from app.config import settings` still works.
    if name == "settings":
        return get_settings()
    raise AttributeError(name)
