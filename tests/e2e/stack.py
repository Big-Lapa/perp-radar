"""Throwaway Kafka and PostgreSQL, and the aggregator running against them."""

import asyncio
import os
import socket
import subprocess
import sys
import time
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import asyncpg
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from testcontainers.community.postgres import PostgresContainer
from testcontainers.core.container import DockerContainer
from testcontainers.core.wait_strategies import LogMessageWaitStrategy

from perp_radar import kafka
from perp_radar.events import Liquidation, Ticker, Trade
from perp_radar.kafka import to_record

TOPICS = [kafka.TRADES, kafka.TICKERS, kafka.LIQUIDATIONS, kafka.DEAD_LETTERS]
# old enough that the minutes are over, young enough not to count as late
START = datetime.now(UTC).replace(second=0, microsecond=0) - timedelta(minutes=5)


def moved(event: Any, seconds: float) -> Any:
    """The same event at `seconds` after START."""
    moment = START + timedelta(seconds=seconds)
    return event.model_copy(update={"event_time": moment, "received_at": moment})


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return int(probe.getsockname()[1])


class Postgres:
    def __init__(self, container: PostgresContainer, port: int) -> None:
        self._container = container
        self._dsn = f"postgresql://perp_radar:perp_radar@127.0.0.1:{port}/perp_radar"
        self.url = self._dsn.replace("postgresql://", "postgresql+asyncpg://")

    def stop(self) -> None:
        self._container.get_wrapped_container().stop()

    def start(self) -> None:
        self._container.get_wrapped_container().start()
        eventually(lambda: self.rows("SELECT 1"), bool)

    def rows(self, query: str) -> list[dict[str, Any]]:
        async def fetch() -> list[dict[str, Any]]:
            connection = await asyncpg.connect(self._dsn, timeout=3)
            try:
                return [dict(row) for row in await connection.fetch(query)]
            finally:
                await connection.close()

        return asyncio.run(fetch())


@contextmanager
def postgres() -> Iterator[Postgres]:
    # a fixed port, because docker may pick another one when the container is restarted
    port = free_port()
    container = PostgresContainer(
        "postgres:18",
        username="perp_radar",
        password="perp_radar",
        dbname="perp_radar",
        driver="asyncpg",
    ).with_bind_ports(5432, port)
    with container:
        yield Postgres(container, port)


class Kafka:
    def __init__(self, address: str) -> None:
        self.address = address

    def create_topics(self, partitions: int) -> None:
        async def create() -> None:
            admin = AIOKafkaAdminClient(bootstrap_servers=self.address)
            await admin.start()
            try:
                await admin.create_topics([NewTopic(name, partitions, 1) for name in TOPICS])
            finally:
                await admin.close()

        asyncio.run(create())

    def send(self, *events: Trade | Ticker | Liquidation) -> None:
        self.send_raw([to_record(event) for event in events])

    def send_raw(self, records: Sequence[tuple[str, bytes, bytes]]) -> None:
        async def send() -> None:
            producer = AIOKafkaProducer(bootstrap_servers=self.address)
            await producer.start()
            try:
                for topic, key, value in records:
                    await producer.send_and_wait(topic, value=value, key=key)
            finally:
                await producer.stop()

        asyncio.run(send())

    def read(self, topic: str) -> list[bytes]:
        async def read() -> list[bytes]:
            consumer = AIOKafkaConsumer(
                topic, bootstrap_servers=self.address, auto_offset_reset="earliest"
            )
            await consumer.start()
            try:
                batches = await consumer.getmany(timeout_ms=5000)
            finally:
                await consumer.stop()
            return [message.value for batch in batches.values() for message in batch]

        return asyncio.run(read())


@contextmanager
def broker(partitions: int = 3, *, rebalance_delay: float = 0) -> Iterator[Kafka]:
    port = free_port()
    # the same image as in docker compose, configured for a single node
    environment = {
        "KAFKA_NODE_ID": "1",
        "KAFKA_PROCESS_ROLES": "broker,controller",
        "KAFKA_CONTROLLER_QUORUM_VOTERS": "1@localhost:9093",
        "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER",
        "KAFKA_LISTENERS": "PLAINTEXT://:9092,CONTROLLER://:9093",
        "KAFKA_ADVERTISED_LISTENERS": f"PLAINTEXT://127.0.0.1:{port}",
        "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT",
        "KAFKA_INTER_BROKER_LISTENER_NAME": "PLAINTEXT",
        "KAFKA_AUTO_CREATE_TOPICS_ENABLE": "false",
        "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1",
        "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
        "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR": "1",
        # how long a new group waits for more members before it shares out partitions
        "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS": str(round(rebalance_delay * 1000)),
    }
    container = DockerContainer("apache/kafka:4.3.0").with_bind_ports(9092, port)
    for name, value in environment.items():
        container.with_env(name, value)
    container.waiting_for(LogMessageWaitStrategy("Kafka Server started"))
    with container:
        cluster = Kafka(f"127.0.0.1:{port}")
        cluster.create_topics(partitions)
        yield cluster


class Aggregator:
    def __init__(self, process: "subprocess.Popen[bytes]", log: Path) -> None:
        self._process = process
        self._log = log

    @property
    def alive(self) -> bool:
        return self._process.poll() is None

    def output(self) -> str:
        return self._log.read_text(errors="replace")


@contextmanager
def aggregator(cluster: Kafka, database: Postgres, folder: Path) -> Iterator[Aggregator]:
    """Starts the service the way it is started by hand, as its own process."""
    log = folder / "aggregator.log"
    environment = os.environ | {
        "KAFKA_BOOTSTRAP_SERVERS": cluster.address,
        "DATABASE_URL": database.url,
        "LOG_LEVEL": "INFO",
    }
    with log.open("wb") as output:
        # run from an empty folder, so a developer's .env is never picked up
        process = subprocess.Popen(
            [sys.executable, "-m", "perp_radar.aggregator"],
            cwd=folder,
            env=environment,
            stdout=output,
            stderr=subprocess.STDOUT,
        )
        try:
            yield Aggregator(process, log)
        finally:
            process.kill()
            process.wait()


def eventually[T](read: Callable[[], T], accept: Callable[[T], bool], *, timeout: float = 60) -> T:
    deadline = time.monotonic() + timeout
    while True:
        try:
            value = read()
        except (OSError, asyncpg.PostgresError, asyncpg.InterfaceError) as error:
            if time.monotonic() > deadline:
                raise AssertionError(f"still failing after {timeout} s") from error
        else:
            if accept(value):
                return value
            if time.monotonic() > deadline:
                raise AssertionError(f"still {value!r} after {timeout} s")
        time.sleep(0.5)
