"""Throwaway MongoDB / Redis / Kafka containers for integration tests.

Each container image matches docker-compose.yml. Kafka runs as the official
apache/kafka image (KRaft). Its host listener has to advertise the exact
host port, so we choose a free port up front and bind it explicitly.
"""

from __future__ import annotations

import socket
import time
import uuid
from collections.abc import Callable

from testcontainers.core.container import DockerContainer

MONGO_IMAGE = "mongo:7"
REDIS_IMAGE = "redis:7-alpine"
KAFKA_IMAGE = "apache/kafka:4.1.1"


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port: int = s.getsockname()[1]
        return port


def wait_until(check: Callable[[], bool], timeout: float, what: str) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if check():
                return
        except Exception:
            pass
        time.sleep(0.25)
    raise TimeoutError(f"{what} not ready after {timeout}s")


def _tcp_open(host: str, port: int) -> bool:
    with socket.create_connection((host, port), timeout=1):
        return True


class MongoContainer(DockerContainer):
    def __init__(self) -> None:
        super().__init__(MONGO_IMAGE)
        self.with_exposed_ports(27017)

    def url(self) -> str:
        return f"mongodb://{self.get_container_host_ip()}:{self.get_exposed_port(27017)}"

    def wait_ready(self) -> None:
        from pymongo import MongoClient

        def ping() -> bool:
            c: MongoClient[dict[str, object]]
            with MongoClient(self.url(), serverSelectionTimeoutMS=500) as c:
                c.admin.command("ping")
            return True

        wait_until(ping, 60, "mongo")


class RedisContainer(DockerContainer):
    def __init__(self) -> None:
        super().__init__(REDIS_IMAGE)
        self.with_exposed_ports(6379)

    def url(self) -> str:
        return f"redis://{self.get_container_host_ip()}:{self.get_exposed_port(6379)}"

    def wait_ready(self) -> None:
        import redis

        def ping() -> bool:
            return bool(redis.Redis.from_url(self.url(), socket_timeout=0.5).ping())

        wait_until(ping, 60, "redis")


class KafkaContainer(DockerContainer):
    def __init__(self) -> None:
        super().__init__(KAFKA_IMAGE)
        self.host_port = free_port()
        self.with_name(f"tds-kafka-{uuid.uuid4().hex[:8]}")
        self.with_bind_ports(9094, self.host_port)
        self.with_envs(
            KAFKA_NODE_ID="1",
            KAFKA_PROCESS_ROLES="broker,controller",
            KAFKA_LISTENERS="PLAINTEXT://:9092,CONTROLLER://:9093,PLAINTEXT_HOST://:9094",
            KAFKA_ADVERTISED_LISTENERS=(
                f"PLAINTEXT://localhost:9092,PLAINTEXT_HOST://localhost:{self.host_port}"
            ),
            KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=(
                "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT"
            ),
            KAFKA_CONTROLLER_QUORUM_VOTERS="1@localhost:9093",
            KAFKA_CONTROLLER_LISTENER_NAMES="CONTROLLER",
            KAFKA_INTER_BROKER_LISTENER_NAME="PLAINTEXT",
            KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR="1",
            KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR="1",
            KAFKA_TRANSACTION_STATE_LOG_MIN_ISR="1",
            KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS="0",
            KAFKA_AUTO_CREATE_TOPICS_ENABLE="false",
        )

    def bootstrap(self) -> str:
        return f"localhost:{self.host_port}"

    def wait_ready(self) -> None:
        wait_until(lambda: _tcp_open("localhost", self.host_port), 90, "kafka port")
        wait_until(
            lambda: "Kafka Server started" in self.get_logs()[0].decode(errors="replace"),
            90,
            "kafka broker",
        )
