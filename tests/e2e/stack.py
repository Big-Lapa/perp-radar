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
from testcontainers.core.network import Network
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


def _limit(container: DockerContainer, cpus: float | None, memory_mb: int | None) -> None:
    """Gives the container a share of the machine: CPU as a quota, memory without swap."""
    limits: dict[str, Any] = {}
    if cpus is not None:
        limits["nano_cpus"] = round(cpus * 1_000_000_000)
    if memory_mb is not None:
        limits["mem_limit"] = f"{memory_mb}m"
        limits["memswap_limit"] = f"{memory_mb}m"
    container.with_kwargs(**limits)


def _limits(container: DockerContainer) -> tuple[float, int]:
    """CPUs and bytes of memory Docker holds the container to."""
    wrapped = container.get_wrapped_container()
    wrapped.reload()
    host = wrapped.attrs["HostConfig"]
    return host["NanoCpus"] / 1_000_000_000, int(host["Memory"])


def _cpu_nanoseconds(container: DockerContainer) -> int:
    """All the CPU time the container has used so far."""
    stats = container.get_wrapped_container().stats(stream=False, one_shot=True)
    return int(stats["cpu_stats"]["cpu_usage"]["total_usage"])


@contextmanager
def private_network() -> Iterator[Network]:
    with Network() as network:
        yield network


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return int(probe.getsockname()[1])


class Postgres:
    def __init__(self, container: PostgresContainer, port: int) -> None:
        self._container = container
        self._dsn = f"postgresql://perp_radar:perp_radar@127.0.0.1:{port}/perp_radar"
        self.url = self._dsn.replace("postgresql://", "postgresql+asyncpg://")
        # for containers on the same private network
        self.internal_url = "postgresql+asyncpg://perp_radar:perp_radar@postgres:5432/perp_radar"

    def limits(self) -> tuple[float, int]:
        return _limits(self._container)

    def cpu_ns(self) -> int:
        return _cpu_nanoseconds(self._container)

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
def postgres(
    *,
    network: Network | None = None,
    cpus: float | None = None,
    memory_mb: int | None = None,
) -> Iterator[Postgres]:
    # a fixed port, because docker may pick another one when the container is restarted
    port = free_port()
    container = PostgresContainer(
        "postgres:18",
        username="perp_radar",
        password="perp_radar",
        dbname="perp_radar",
        driver="asyncpg",
    ).with_bind_ports(5432, port)
    if network is not None:
        container.with_network(network).with_network_aliases("postgres")
    _limit(container, cpus, memory_mb)
    with container:
        yield Postgres(container, port)


class Kafka:
    def __init__(
        self,
        address: str,
        container: DockerContainer | None = None,
        internal_address: str | None = None,
    ) -> None:
        self.address = address
        # where other containers on the private network find it
        self.internal_address = internal_address
        self._container = container

    def limits(self) -> tuple[float, int]:
        assert self._container is not None
        return _limits(self._container)

    def cpu_ns(self) -> int:
        assert self._container is not None
        return _cpu_nanoseconds(self._container)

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
def broker(
    partitions: int = 3,
    *,
    rebalance_delay: float = 0,
    network: Network | None = None,
    cpus: float | None = None,
    memory_mb: int | None = None,
    heap_mb: int | None = None,
) -> Iterator[Kafka]:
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
    internal = None
    if network is not None:
        # one door for the host, one for the containers beside it
        internal = "kafka:19092"
        environment |= {
            "KAFKA_LISTENERS": "EXTERNAL://:9092,INTERNAL://:19092,CONTROLLER://:9093",
            "KAFKA_ADVERTISED_LISTENERS": f"EXTERNAL://127.0.0.1:{port},INTERNAL://{internal}",
            "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": (
                "EXTERNAL:PLAINTEXT,INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT"
            ),
            "KAFKA_INTER_BROKER_LISTENER_NAME": "INTERNAL",
        }
    if heap_mb is not None:
        environment["KAFKA_HEAP_OPTS"] = f"-Xms{heap_mb}m -Xmx{heap_mb}m"
    container = DockerContainer("apache/kafka:4.3.0").with_bind_ports(9092, port)
    if network is not None:
        container.with_network(network).with_network_aliases("kafka")
    _limit(container, cpus, memory_mb)
    for name, value in environment.items():
        container.with_env(name, value)
    container.waiting_for(LogMessageWaitStrategy("Kafka Server started"))
    with container:
        cluster = Kafka(f"127.0.0.1:{port}", container, internal)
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


class AggregatorContainer:
    def __init__(self, container: DockerContainer, log: Path) -> None:
        self._container = container
        self._log = log

    @property
    def alive(self) -> bool:
        wrapped = self._container.get_wrapped_container()
        wrapped.reload()
        return bool(wrapped.status == "running")

    def output(self) -> str:
        stdout, stderr = self._container.get_logs()
        return (stdout + stderr).decode(errors="replace")

    def limits(self) -> tuple[float, int]:
        return _limits(self._container)

    def cpu_ns(self) -> int:
        return _cpu_nanoseconds(self._container)

    def save_output(self) -> None:
        self._log.write_text(self.output(), encoding="utf-8")


_IMAGE = "perp-radar-aggregator:loadtest"


def aggregator_image() -> str:
    """Builds the image of the service, quickly when nothing it is made of has changed."""
    root = Path(__file__).resolve().parents[2]
    build = subprocess.run(
        ["docker", "build", "--tag", _IMAGE, str(root)],
        capture_output=True,
        text=True,
        check=False,
    )
    if build.returncode:
        raise RuntimeError(
            f"the image was not built:\n{build.stdout[-2000:]}{build.stderr[-2000:]}"
        )
    return _IMAGE


@contextmanager
def aggregator_container(
    cluster: Kafka,
    database: Postgres,
    image: str,
    network: Network,
    folder: Path,
    *,
    cpus: float,
    memory_mb: int,
) -> Iterator[AggregatorContainer]:
    """Starts the service in its own container beside the broker and the database."""
    assert cluster.internal_address is not None
    container = (
        DockerContainer(image)
        .with_env("KAFKA_BOOTSTRAP_SERVERS", cluster.internal_address)
        .with_env("DATABASE_URL", database.internal_url)
        .with_env("LOG_LEVEL", "INFO")
        .with_network(network)
    )
    _limit(container, cpus, memory_mb)
    with container:
        service = AggregatorContainer(container, folder / "aggregator.log")
        try:
            yield service
        finally:
            service.save_output()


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
