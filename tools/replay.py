"""Plays a recording into an empty environment and measures how fast it is aggregated.

    uv run python -m tools.replay data/recordings/<file>.jsonl --aggregators 3

Needs Docker: Kafka and PostgreSQL are started for the run and removed after it.
The whole file is loaded first, so nothing but the aggregators is being measured.
"""

import argparse
import asyncio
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

from perp_radar import kafka
from perp_radar.aggregator.__main__ import GROUP
from perp_radar.aggregator.consumer import TOPICS
from perp_radar.db import upgrade
from perp_radar.events import DeadLetter
from tests.e2e.stack import Aggregator, Postgres, aggregator, broker, postgres
from tools.loadtest import (
    Recorded,
    Sample,
    Summary,
    Totals,
    assigned_counts,
    consumer_lag,
    dead_totals,
    from_line,
    group_problems,
    problems,
    recorded_totals,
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
    services: Sequence[Aggregator],
    limit: float,
    progress: Callable[[Sample], None],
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


def replay(
    path: Path,
    folder: Path,
    *,
    aggregators: int = 1,
    timeout: float = 3600,
    progress: Callable[[Sample], None] = lambda sample: None,
) -> Report:
    """Runs one recording through the aggregators. Their logs are left in `folder`."""
    if not 1 <= aggregators <= _PARTITIONS:
        raise ValueError(f"aggregators must be between 1 and {_PARTITIONS}, not {aggregators}")
    expected = recorded_totals(_records(path))
    with (
        broker(_PARTITIONS, rebalance_delay=_REBALANCE_DELAY) as cluster,
        postgres() as database,
    ):
        total = asyncio.run(_load(cluster.address, path))
        if not total:
            raise ValueError(f"{path} holds no events")
        ends = asyncio.run(_ends(cluster.address))
        # done once up front, or several processes would be creating the tables at once
        upgrade(database.url)
        with ExitStack() as running:
            began = time.monotonic()
            services = []
            for number in range(1, aggregators + 1):
                own = folder / f"aggregator-{number}"
                own.mkdir(exist_ok=True)
                services.append(running.enter_context(aggregator(cluster, database, own)))
            samples = asyncio.run(
                _drain(
                    cluster.address,
                    ends,
                    total,
                    lambda: time.monotonic() - began,
                    services,
                    timeout,
                    progress,
                )
            )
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
        ceiling=speedup_ceiling(sizes, aggregators),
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
        timeout=arguments.timeout,
        progress=progress,
    )
    _print(report)
    return 1 if report.problems else 0


if __name__ == "__main__":
    sys.exit(main())
