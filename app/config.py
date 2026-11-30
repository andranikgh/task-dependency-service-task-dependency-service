from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """All runtime configuration. Every field can be set through the
    environment (or .env) using its upper-case name."""

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # MongoDB: explicit timeouts so an outage fails fast instead of hanging.
    mongodb_url: str = "mongodb://localhost:27017"
    mongodb_db: str = "taskdb"
    mongodb_collection: str = "tasks"
    mongo_server_selection_timeout_ms: int = 2000
    mongo_connect_timeout_ms: int = 2000
    mongo_socket_timeout_ms: int = 5000

    # Redis: a cache only, so it gets short timeouts.
    redis_url: str = "redis://localhost:6379"
    redis_socket_timeout_s: float = 0.1
    redis_connect_timeout_s: float = 0.1

    # Kafka
    kafka_bootstrap_servers: str = "localhost:9092"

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
