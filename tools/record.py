"""Saves a stretch of the market data topics to a file, for replaying later.

    uv run python -m tools.record --since 2026-01-15T12:00:00+00:00

Reads without a consumer group, so the offsets of the services are not touched.
"""

import argparse
import asyncio
import sys
import time
from collections import Counter
from collections.abc import Iterator
from datetime import UTC, datetime
from itertools import islice
from pathlib import Path

from aiokafka import AIOKafkaConsumer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient

from perp_radar.aggregator.consumer import TOPICS
from perp_radar.config import Settings
from tools.loadtest import Recorded, from_line, merge, to_line

_FOLDER = Path("data/recordings")
_STALLED_AFTER = 30.0


async def _connect(bootstrap: str) -> AIOKafkaConsumer:
    # partitions start from the oldest record as soon as they are assigned; asking for
    # that with a seek afterwards races with the default reset to the newest one
    consumer = AIOKafkaConsumer(
        bootstrap_servers=bootstrap, enable_auto_commit=False, auto_offset_reset="earliest"
    )
    await consumer.start()
    return consumer


async def partitions_of(bootstrap: str, topics: list[str]) -> list[TopicPartition]:
    # a consumer only learns about the partitions of topics it is subscribed to
    admin = AIOKafkaAdminClient(bootstrap_servers=bootstrap)
    await admin.start()
    try:
        described = await admin.describe_topics(topics)
    finally:
        await admin.close()
    partitions = [
        TopicPartition(topic["topic"], partition["partition"])
        for topic in described
        for partition in topic["partitions"]
    ]
    if not partitions:
        raise RuntimeError(f"none of {topics} exist")
    return sorted(partitions)


async def _plan(
    consumer: AIOKafkaConsumer, partitions: list[TopicPartition], since: datetime | None
) -> dict[TopicPartition, int]:
    """Positions the consumer and returns where every partition ends right now."""
    consumer.assign(partitions)
    ends: dict[TopicPartition, int] = await consumer.end_offsets(partitions)
    if since is not None:
        at = int(since.timestamp() * 1000)
        found = await consumer.offsets_for_times(dict.fromkeys(partitions, at))
        for partition in partitions:
            first = found[partition]
            consumer.seek(partition, ends[partition] if first is None else first.offset)
    return ends


def _read(
    runner: asyncio.Runner, consumer: AIOKafkaConsumer, partition: TopicPartition, end: int
) -> Iterator[Recorded]:
    """One partition up to `end`, fetched only as far as it is consumed."""
    progressed = time.monotonic()
    while runner.run(consumer.position(partition)) < end:
        batches = runner.run(consumer.getmany(partition, timeout_ms=1000, max_records=2000))
        messages = batches.get(partition, [])
        if messages:
            progressed = time.monotonic()
        elif time.monotonic() - progressed > _STALLED_AFTER:
            raise RuntimeError(f"nothing arrives from {partition}")
        for message in messages:
            if message.offset >= end:
                return
            yield Recorded(
                message.topic, message.key or b"", message.value or b"", message.timestamp
            )


def record(bootstrap: str, path: Path, *, events: int, since: datetime | None = None) -> int:
    """Writes up to `events` records, oldest first, and returns how many there were.

    Stops where the topics ended when it started.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    # one event loop for the whole run, so the merge below can stay a plain generator
    with asyncio.Runner() as runner:
        consumer = runner.run(_connect(bootstrap))
        try:
            partitions = runner.run(partitions_of(bootstrap, TOPICS))
            ends = runner.run(_plan(consumer, partitions, since))
            streams = [_read(runner, consumer, partition, end) for partition, end in ends.items()]
            with path.open("w", encoding="utf-8", newline="\n") as file:
                for item in islice(merge(streams), events):
                    file.write(to_line(item) + "\n")
                    count += 1
        finally:
            runner.run(consumer.stop())
    return count


def _describe(path: Path) -> None:
    topics: Counter[str] = Counter()
    first = last = previous = 0
    longest_gap = 0
    with path.open(encoding="utf-8") as file:
        for line in file:
            item = from_line(line)
            topics[item.topic] += 1
            first = first or item.ts
            longest_gap = max(longest_gap, item.ts - previous) if previous else 0
            previous = last = max(last, item.ts)
    for topic, count in sorted(topics.items()):
        print(f"{topic}: {count}")
    if first:
        start, end = (datetime.fromtimestamp(ms / 1000, UTC) for ms in (first, last))
        print(f"from {start:%Y-%m-%d %H:%M:%S} to {end:%H:%M:%S} UTC, {end - start}")
        # a long silence means an ingestor was down and the window is not continuous
        print(f"longest pause between events: {longest_gap / 1000:.1f} s")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--events", type=int, default=1_000_000)
    parser.add_argument("--since", type=datetime.fromisoformat, help="ISO time with an offset")
    parser.add_argument("--out", type=Path)
    parser.add_argument("--bootstrap", help="default: KAFKA_BOOTSTRAP_SERVERS")
    arguments = parser.parse_args()
    path = arguments.out or _FOLDER / f"{datetime.now(UTC):%Y%m%dT%H%M%S}.jsonl"
    bootstrap = arguments.bootstrap or Settings().kafka_bootstrap_servers
    count = record(bootstrap, path, events=arguments.events, since=arguments.since)
    print(f"{count} events written to {path}")
    _describe(path)
    return 0 if count else 1


if __name__ == "__main__":
    sys.exit(main())
