"""Recording topics to a file and playing it into an empty environment.

Needs Docker and is only run when asked for: uv run pytest -m e2e
"""

import asyncio
import json
import time
from collections.abc import Iterator
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest
from aiokafka.admin import AIOKafkaAdminClient

from perp_radar.events import Liquidation, Ticker, Trade
from tests.e2e.stack import Kafka, broker, moved
from tests.market import liquidation, ticker, trade
from tools.loadtest import Recorded, Totals, from_line
from tools.record import record
from tools.replay import replay

pytestmark = pytest.mark.e2e

# two symbols over two minutes
FIRST: list[Trade | Ticker | Liquidation] = [
    moved(trade(0, "100", "1"), 1),
    moved(trade(0, "101", "2"), 2),
    moved(trade(0, "2000", "4", symbol="ETHUSDT"), 3),
    moved(ticker(0), 30),
]
SECOND: list[Trade | Ticker | Liquidation] = [
    moved(trade(0, "102", "1"), 61),
    moved(liquidation(0, "long", price="100", qty="2"), 62),
    moved(trade(0, "103", "1"), 70),
]
EVERYTHING = len(FIRST) + len(SECOND)


@pytest.fixture(scope="module")
def source() -> Iterator[tuple[Kafka, datetime]]:
    """A broker holding two batches, and the moment between them."""
    with broker() as cluster:
        cluster.send(*FIRST)
        time.sleep(1)
        between = datetime.now(UTC)
        time.sleep(1)
        cluster.send(*SECOND)
        yield cluster, between


def lines(path: Path) -> list[Recorded]:
    return [from_line(line) for line in path.read_text(encoding="utf-8").splitlines()]


def event_ids(records: list[Recorded]) -> list[str]:
    return [json.loads(item.value)["event_id"] for item in records]


def groups(cluster: Kafka) -> list[object]:
    async def listed() -> list[object]:
        admin = AIOKafkaAdminClient(bootstrap_servers=cluster.address)
        await admin.start()
        try:
            return list(await admin.list_consumer_groups())
        finally:
            await admin.close()

    return asyncio.run(listed())


def test_everything_is_recorded_without_a_consumer_group(
    source: tuple[Kafka, datetime], tmp_path: Path
) -> None:
    cluster, _ = source
    path = tmp_path / "all.jsonl"

    # asking for more than there is must end, not wait for new events
    count = record(cluster.address, path, events=1000)

    found = lines(path)
    assert count == len(found) == EVERYTHING
    assert sorted(event_ids(found)) == sorted(event.event_id for event in FIRST + SECOND)
    # trades of one symbol share a partition, so they come out in the order they went in
    btc = [i for i in event_ids(found) if i in {e.event_id for e in FIRST[:2] + SECOND[::2]}]
    assert btc == [event.event_id for event in FIRST[:2] + SECOND[::2]]
    assert groups(cluster) == []


def test_recording_stops_at_the_requested_number(
    source: tuple[Kafka, datetime], tmp_path: Path
) -> None:
    cluster, _ = source
    path = tmp_path / "some.jsonl"

    assert record(cluster.address, path, events=len(FIRST)) == len(FIRST)

    # the earliest ones, across all three topics
    assert sorted(event_ids(lines(path))) == sorted(event.event_id for event in FIRST)


def test_recording_can_start_later(source: tuple[Kafka, datetime], tmp_path: Path) -> None:
    cluster, between = source
    path = tmp_path / "later.jsonl"

    record(cluster.address, path, events=1000, since=between)

    assert sorted(event_ids(lines(path))) == sorted(event.event_id for event in SECOND)


def test_replayed_recording_gives_the_same_bars(
    source: tuple[Kafka, datetime], tmp_path: Path
) -> None:
    cluster, _ = source
    path = tmp_path / "all.jsonl"
    record(cluster.address, path, events=1000)

    report = replay(path, tmp_path)

    assert report.problems == []
    assert report.stored == report.expected == Totals(5, Decimal(9), Decimal(200))
    assert report.dead_letters == 0
    # BTCUSDT in both minutes, ETHUSDT in the first
    assert report.bars == 3
    assert report.summary.total == EVERYTHING
    assert report.summary.samples[-1].lag == 0


def test_several_aggregators_share_a_recording(
    source: tuple[Kafka, datetime], tmp_path: Path
) -> None:
    cluster, _ = source
    path = tmp_path / "all.jsonl"
    record(cluster.address, path, events=1000)

    report = replay(path, tmp_path, aggregators=2)

    # includes the group having settled at once
    assert report.problems == []
    assert report.stored == report.expected == Totals(5, Decimal(9), Decimal(200))
    assert report.dead_letters == 0
    assert report.bars == 3
    assert report.summary.samples[-1].lag == 0
    # half of the 6 partitions of each of the 3 topics
    assert report.assigned == [9, 9]
    assert 1 <= report.ceiling <= 2
    assert (tmp_path / "aggregator-1" / "aggregator.log").exists()
    assert (tmp_path / "aggregator-2" / "aggregator.log").exists()
