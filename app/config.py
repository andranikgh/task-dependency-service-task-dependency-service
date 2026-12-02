from functools import lru_cache
from typing import Literal

from pydantic import Field, field_validator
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
    mongodb_db: str = Field(default="taskdb", min_length=1)
    mongodb_collection: str = Field(default="tasks", min_length=1)
    mongo_timeout_ms: int = Field(default=2000, gt=0)
    mongo_server_selection_timeout_ms: int = Field(default=2000, gt=0)
    mongo_connect_timeout_ms: int = Field(default=2000, gt=0)
    mongo_socket_timeout_ms: int = Field(default=5000, gt=0)

    # Redis: a cache only, so it gets short timeouts.
    redis_url: str = "redis://localhost:6379"
    redis_socket_timeout_s: float = Field(default=0.1, gt=0, le=5)
    redis_connect_timeout_s: float = Field(default=0.1, gt=0, le=5)
    redis_retries: int = Field(default=1, ge=0, le=3)

    # Chain cache. Staleness bound for ancestor changes: ttl * (1 + jitter).
    chain_cache_enabled: bool = True
    chain_cache_ttl_s: float = Field(default=30.0, gt=0)
    chain_cache_ttl_jitter: float = Field(default=0.1, ge=0, lt=1)
    # Responses larger than this are served but not cached.
    chain_cache_max_bytes: int = Field(default=1_000_000, gt=0)
    cache_breaker_failures: int = Field(default=5, ge=1)
    cache_breaker_reset_s: float = Field(default=10.0, gt=0)

    # Sent as Retry-After with 503 responses when MongoDB is unavailable.
    store_retry_after_s: int = Field(default=5, ge=1)

    # Kafka / ingestion
    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_topic: str = Field(default="tasks.events", min_length=1)
    kafka_dlq_topic: str = Field(default="tasks.events.dlq", min_length=1)
    kafka_group_id: str = Field(default="task-dependency-service", min_length=1)
    # Lower than the client default (5 min) so a topic created after start-up
    # is picked up quickly.
    kafka_metadata_max_age_ms: int = Field(default=30_000, gt=0)
    # Run the consumer inside the API process. Set false when scaling ingestion
    # out with `python -m app.worker`.
    ingest_enabled: bool = True
    ingest_batch_max_records: int = Field(default=500, ge=1, le=10_000)
    ingest_poll_timeout_ms: int = Field(default=1000, ge=1)
    ingest_write_attempts: int = Field(default=5, ge=1)
    ingest_retry_base_s: float = Field(default=0.2, ge=0)
    ingest_retry_max_s: float = Field(default=5.0, ge=0)
    # Graceful-shutdown budget for the in-flight batch (keep it below the
    # orchestrator's kill timeout, e.g. Docker's 10 s default).
    ingest_shutdown_timeout_s: float = Field(default=8.0, gt=0)

    # Dependency chain: ancestors beyond the cap are reported as
    # issue=max_depth_exceeded. Segment = ancestors fetched per round trip;
    # bounded segments keep $graphLookup cost linear in chain length.
    chain_max_depth: int = Field(default=1000, ge=1)
    chain_segment_size: int = Field(default=500, ge=2, le=5000)

    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = "INFO"
    log_json: bool = True

    @field_validator("log_level", mode="before")
    @classmethod
    def _upper(cls, v: object) -> object:
        return v.upper() if isinstance(v, str) else v


@lru_cache
def get_settings() -> Settings:
    return Settings()


def __getattr__(name: str) -> Settings:
    # Backwards compatibility: `from app.config import settings` still works.
    if name == "settings":
        return get_settings()
    raise AttributeError(name)
