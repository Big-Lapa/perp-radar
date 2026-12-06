"""Plays a recording into an empty environment and measures how fast it is aggregated.

    uv run python -m tools.replay data/recordings/<file>.jsonl --aggregators 3
    uv run python -m tools.replay data/recordings/<file>.jsonl --server 4

Needs Docker: Kafka and PostgreSQL are started for the run and removed after it.
The whole file is loaded first, so nothing but the aggregators is being measured.
With --server everything runs in containers that hold a small server's share of
CPU and memory, and the report says how busy each of them was.
"""

import argparse
import asyncio
import statistics
import sys
import tempfile
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import ExitStack
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.admin import AIOKafkaAdminClient
from aiokafka.errors import KafkaError
from testcontainers.core.network import Network

from perp_radar import kafka
from perp_radar.aggregator.__main__ import GROUP
from perp_radar.aggregator.consumer import TOPICS
from perp_radar.db import upgrade
from perp_radar.events import DeadLetter
from tests.e2e.stack import (
    Aggregator,
    AggregatorContainer,
    Kafka,
    Postgres,
    aggregator,
    aggregator_container,
    aggregator_image,
    broker,
    postgres,
    private_network,
)
from tools.loadtest import (
    Recorded,
    Sample,
    Server,
    Summary,
    Totals,
    assigned_counts,
    consumer_lag,
    cpu_percent,
    dead_totals,
    from_line,
    group_problems,
    problems,
    recorded_totals,
    server_of,
    speedup_ceiling,
    summarize,
)
from tools.record import partitions_of

# as in docker compose
_PARTITIONS = 6
_CHUNK = 10_000
# a run with several aggregators takes seconds, a coarser step would show in its speed
_INTERVAL = 0.25
# processes started together join within this, so none of them gets a head start
_REBALANCE_DELAY = 10.0

_STORED = """
SELECT
    count(*) AS bars,
    coalesce(sum(trade_count), 0)::bigint AS trades,
    coalesce(sum(volume), 0) AS volume,
    coalesce(sum(liq_long_usd + liq_short_usd), 0) AS liquidated
FROM bars_1m
"""


@dataclass(frozen=True)
class Report:
    summary: Summary
    expected: Totals
    stored: Totals
    dead: Totals
    dead_letters: int
    bars: int
    # partitions held by each aggregator
    assigned: list[int]
    # the speedup over one aggregator that the spread of the keys allows
    ceiling: float
    # average CPU of each kind of container as a share of its limit, empty without --server
    utilization: dict[str, float]
    problems: list[str]


def _records(path: Path) -> Iterator[Recorded]:
    with path.open(encoding="utf-8") as file:
        for line in file:
            yield from_line(line)


async def _load(bootstrap: str, path: Path) -> int:
    producer = AIOKafkaProducer(bootstrap_servers=bootstrap, enable_idempotence=True, linger_ms=20)
    await producer.start()
    count = 0
    try:
        deliveries = []
        for item in _records(path):
            deliveries.append(await producer.send(item.topic, value=item.value, key=item.key))
            count += 1
            if len(deliveries) == _CHUNK:
                await asyncio.gather(*deliveries)
                deliveries.clear()
        await asyncio.gather(*deliveries)
    finally:
        await producer.stop()
    return count


async def _committed(admin: AIOKafkaAdminClient) -> dict[tuple[str, int], int]:
    try:
        offsets = await admin.list_consumer_group_offsets(GROUP)
    except KafkaError:
        # a new broker has no coordinator until the first consumer asks for one
        return {}
    return {(p.topic, p.partition): at.offset for p, at in offsets.items() if at.offset >= 0}


async def _ends(bootstrap: str) -> dict[tuple[str, int], int]:
    consumer = AIOKafkaConsumer(bootstrap_servers=bootstrap)
    await consumer.start()
    try:
        partitions = await partitions_of(bootstrap, TOPICS)
        ends = await consumer.end_offsets(partitions)
        return {(p.topic, p.partition): n for p, n in ends.items()}
    finally:
        await consumer.stop()


async def _drain(
    bootstrap: str,
    ends: Mapping[tuple[str, int], int],
    total: int,
    start: Callable[[], float],
    services: Sequence[Aggregator | AggregatorContainer],
    limit: float,
    progress: Callable[[Sample], None],
    on_first_commit: Callable[[], None] = lambda: None,
) -> list[Sample]:
    admin = AIOKafkaAdminClient(bootstrap_servers=bootstrap)
    await admin.start()
    try:
        samples = [Sample(0, total)]
        while samples[-1].lag:
            await asyncio.sleep(_INTERVAL)
            lag = consumer_lag(ends, await _committed(admin))
            samples.append(Sample(start(), lag))
            progress(samples[-1])
            if samples[-1].lag < total and samples[-2].lag == total:
                on_first_commit()
            for service in services:
                if not service.alive:
                    raise RuntimeError(f"an aggregator stopped:\n{service.output()[-4000:]}")
            if samples[-1].seconds > limit:
                break
        return samples
    finally:
        await admin.close()


async def _dead_letters(bootstrap: str) -> list[DeadLetter]:
    consumer = AIOKafkaConsumer(
        bootstrap_servers=bootstrap, enable_auto_commit=False, auto_offset_reset="earliest"
    )
    await consumer.start()
    try:
        partitions = await partitions_of(bootstrap, [kafka.DEAD_LETTERS])
        ends = await consumer.end_offsets(partitions)
        consumer.assign(partitions)
        letters: list[DeadLetter] = []
        pending = {p for p, end in ends.items() if end}
        while pending:
            batches = await consumer.getmany(*pending, timeout_ms=1000)
            for messages in batches.values():
                letters.extend(DeadLetter.model_validate_json(m.value) for m in messages)
            pending = {p for p in pending if await consumer.position(p) < ends[p]}
        return letters
    finally:
        await consumer.stop()


def _stored(database: Postgres) -> tuple[int, Totals]:
    [row] = database.rows(_STORED)
    return row["bars"], Totals(row["trades"], row["volume"], row["liquidated"])


def _open_broker(stack: ExitStack, server: Server | None, network: Network | None) -> Kafka:
    if server is None:
        return stack.enter_context(broker(_PARTITIONS, rebalance_delay=_REBALANCE_DELAY))
    return stack.enter_context(
        broker(
            _PARTITIONS,
            rebalance_delay=_REBALANCE_DELAY,
            network=network,
            cpus=server.kafka_cpus,
            memory_mb=server.kafka_memory_mb,
            heap_mb=server.kafka_heap_mb,
        )
    )


def _open_postgres(stack: ExitStack, server: Server | None, network: Network | None) -> Postgres:
    if server is None:
        return stack.enter_context(postgres())
    return stack.enter_context(
        postgres(network=network, cpus=server.postgres_cpus, memory_mb=server.postgres_memory_mb)
    )


def _start_aggregators(
    stack: ExitStack,
    cluster: Kafka,
    database: Postgres,
    folder: Path,
    count: int,
    server: Server | None,
    network: Network | None,
    image: str,
) -> list[Aggregator | AggregatorContainer]:
    services: list[Aggregator | AggregatorContainer] = []
    for number in range(1, count + 1):
        own = folder / f"aggregator-{number}"
        own.mkdir(exist_ok=True)
        if server is None or network is None:
            services.append(stack.enter_context(aggregator(cluster, database, own)))
        else:
            container = aggregator_container(
                cluster,
                database,
                image,
                network,
                own,
                cpus=server.aggregator_cpus,
                memory_mb=server.aggregator_memory_mb,
            )
            services.append(stack.enter_context(container))
    return services


def _counters(
    cluster: Kafka, database: Postgres, services: Sequence[Aggregator | AggregatorContainer]
) -> tuple[float, dict[str, list[int]]]:
    """CPU time used so far by every container, and when it was read."""
    containers = [s for s in services if isinstance(s, AggregatorContainer)]
    return time.monotonic(), {
        "kafka": [cluster.cpu_ns()],
        "postgres": [database.cpu_ns()],
        "aggregator": [s.cpu_ns() for s in containers],
    }


def _utilization(
    before: tuple[float, dict[str, list[int]]],
    after: tuple[float, dict[str, list[int]]],
    server: Server,
) -> dict[str, float]:
    limits = {
        "kafka": server.kafka_cpus,
        "postgres": server.postgres_cpus,
        "aggregator": server.aggregator_cpus,
    }
    seconds = after[0] - before[0]
    return {
        name: statistics.fmean(
            cpu_percent(start, end, seconds, limit)
            for start, end in zip(before[1][name], after[1][name], strict=True)
        )
        for name, limit in limits.items()
    }


def replay(
    path: Path,
    folder: Path,
    *,
    aggregators: int = 1,
    server: Server | None = None,
    timeout: float = 3600,
    progress: Callable[[Sample], None] = lambda sample: None,
) -> Report:
    """Runs one recording through the aggregators. Their logs are left in `folder`."""
    if server is not None and aggregators != 1:
        raise ValueError("give either aggregators or a server, the server has its own number")
    count = server.aggregators if server else aggregators
    if not 1 <= count <= _PARTITIONS:
        raise ValueError(f"aggregators must be between 1 and {_PARTITIONS}, not {count}")
    expected = recorded_totals(_records(path))
    # built before anything runs, so that it is not part of any wait
    image = aggregator_image() if server else ""
    with ExitStack() as stack:
        network = stack.enter_context(private_network()) if server else None
        cluster = _open_broker(stack, server, network)
        database = _open_postgres(stack, server, network)
        total = asyncio.run(_load(cluster.address, path))
        if not total:
            raise ValueError(f"{path} holds no events")
        ends = asyncio.run(_ends(cluster.address))
        # done once up front, or several processes would be creating the tables at once
        upgrade(database.url)
        with ExitStack() as running:
            began = time.monotonic()
            services = _start_aggregators(
                running, cluster, database, folder, count, server, network, image
            )
            readings: list[tuple[float, dict[str, list[int]]]] = []

            def first_commit() -> None:
                # the wait for the group and the start of Python are not part of the work
                if server:
                    readings.append(_counters(cluster, database, services))

            samples = asyncio.run(
                _drain(
                    cluster.address,
                    ends,
                    total,
                    lambda: time.monotonic() - began,
                    services,
                    timeout,
                    progress,
                    first_commit,
                )
            )
            after = _counters(cluster, database, services) if server else None
            assigned = [assigned_counts(service.output()) for service in services]
        summary = summarize(total, samples)
        bars, stored = _stored(database)
        letters = asyncio.run(_dead_letters(cluster.address))
    dead = dead_totals(letters)
    sizes = [sum(ends.get((topic, n), 0) for topic in TOPICS) for n in range(_PARTITIONS)]
    return Report(
        summary=summary,
        expected=expected,
        stored=stored,
        dead=dead,
        dead_letters=len(letters),
        bars=bars,
        assigned=[counts[-1] if counts else 0 for counts in assigned],
        ceiling=speedup_ceiling(sizes, count),
        utilization=(
            _utilization(readings[0], after, server) if server and after and readings else {}
        ),
        problems=problems(expected, stored, dead)
        + group_problems(assigned, len(TOPICS) * _PARTITIONS),
    )


def _print(report: Report) -> None:
    summary = report.summary
    print(f"{summary.total} events in {summary.seconds:.1f} s, from the start of the processes")
    print(f"{summary.events_per_second:,.0f} events/s overall")
    if summary.steady_events_per_second is not None:
        print(f"{summary.steady_events_per_second:,.0f} events/s from the first commit on")
    print(
        f"{report.bars} bars, {report.stored.trades} trades stored, "
        f"{report.dead_letters} dead letters"
    )
    print(
        f"partitions per aggregator: {report.assigned}, "
        f"the keys allow x{report.ceiling:.2f} over one"
    )
    if report.utilization:
        busy = ", ".join(f"{name} {percent:.0f}%" for name, percent in report.utilization.items())
        print(f"CPU in use, of the limit of each: {busy}")
    for problem in report.problems:
        print("problem:", problem)
    if not report.problems:
        print("trades, volume and liquidations match the recording")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("recording", type=Path)
    parser.add_argument(
        "--aggregators", type=int, default=1, choices=range(1, _PARTITIONS + 1), help="processes"
    )
    parser.add_argument(
        "--server",
        type=int,
        choices=(2, 4, 8),
        help="run in containers on a server of this many vCPU",
    )
    parser.add_argument("--timeout", type=float, default=3600, help="seconds")
    parser.add_argument("--folder", type=Path, help="where to leave the log of the aggregator")
    arguments = parser.parse_args()
    folder = arguments.folder or Path(tempfile.mkdtemp(prefix=f"replay-{datetime.now():%H%M%S}-"))
    folder.mkdir(parents=True, exist_ok=True)
    print(f"aggregator logs: {folder}")

    def progress(sample: Sample) -> None:
        print(f"{sample.seconds:7.1f} s  lag {sample.lag}", flush=True)

    report = replay(
        arguments.recording.resolve(),
        folder.resolve(),
        aggregators=arguments.aggregators,
        server=server_of(arguments.server) if arguments.server else None,
        timeout=arguments.timeout,
        progress=progress,
    )
    _print(report)
    return 1 if report.problems else 0


if __name__ == "__main__":
    sys.exit(main())
