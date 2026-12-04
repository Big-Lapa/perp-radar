"""The aggregator has to outlive its database."""

from collections.abc import Sequence
from datetime import date, datetime
from decimal import Decimal
from typing import Any

import pytest

from perp_radar import kafka
from perp_radar.aggregator.bars import Bar, LiveState
from perp_radar.aggregator.consumer import AggregatorService
from perp_radar.aggregator.engine import Aggregator
from perp_radar.db import StoreUnavailable
from perp_radar.events import DeadLetter, Liquidation, Ticker, Trade
from tests.market import Clock, MemoryStore, ticker, trade
from tests.test_aggregator_service import Message, TopicPartition, message

TRADES = TopicPartition(kafka.TRADES, 0)
TICKERS = TopicPartition(kafka.TICKERS, 0)


class Done(Exception):
    """Ends the otherwise endless run()."""


class LogConsumer:
    """Keeps the topics, so that rewinding really reads them again."""

    def __init__(self, *events: Trade | Ticker | Liquidation, batch: int, polls: int) -> None:
        self.log: dict[TopicPartition, list[Message]] = {}
        for event in events:
            record = message(event)
            partition = TopicPartition(record.topic, record.partition)
            stored = self.log.setdefault(partition, [])
            stored.append(record._replace(offset=len(stored)))
        self.position = {partition: 0 for partition in self.log}
        self.committed_offsets: dict[TopicPartition, int] = {}
        self.commits: list[dict[TopicPartition, int]] = []
        self.rewinds: list[tuple[str, int | None]] = []
        self.batch = batch
        self.polls = polls
        self.fetching = False

    async def getmany(self, *, timeout_ms: int) -> dict[TopicPartition, list[Message]]:
        if not self.polls:
            raise Done
        self.polls -= 1
        # right after a seek a real consumer often has nothing fetched yet
        if self.fetching:
            self.fetching = False
            return {}
        grouped = {}
        for partition, stored in self.log.items():
            start = self.position[partition]
            found = stored[start : start + self.batch]
            if found:
                grouped[partition] = found
                self.position[partition] = start + len(found)
        return grouped

    async def commit(self, offsets: dict[Any, int]) -> None:
        converted = {TopicPartition(p.topic, p.partition): n for p, n in offsets.items()}
        self.commits.append(converted)
        self.committed_offsets.update(converted)

    def assignment(self) -> set[TopicPartition]:
        return set(self.log)

    async def committed(self, partition: TopicPartition) -> int | None:
        return self.committed_offsets.get(partition)

    def seek(self, partition: TopicPartition, offset: int) -> None:
        self.rewinds.append((partition.topic, offset))
        self.position[partition] = offset
        self.fetching = True

    async def seek_to_beginning(self, *partitions: TopicPartition) -> None:
        for partition in partitions:
            self.rewinds.append((partition.topic, None))
            self.position[partition] = 0
        self.fetching = True


class FlakyStore(MemoryStore):
    def __init__(self) -> None:
        super().__init__()
        # method name -> the numbers of the calls that fail, counted from 1
        self.failures: dict[str, set[int]] = {}
        self.error: Exception = StoreUnavailable("database is down")
        self.calls: dict[str, int] = {}
        self.live: list[LiveState] = []

    def _call(self, name: str) -> None:
        self.calls[name] = self.calls.get(name, 0) + 1
        if self.calls[name] in self.failures.get(name, set()):
            raise self.error

    async def load_bar(self, exchange: str, symbol: str, ts: datetime) -> Bar | None:
        self._call("load_bar")
        return await super().load_bar(exchange, symbol, ts)

    async def save_bars(self, bars: Sequence[Bar]) -> None:
        self._call("save_bars")
        await super().save_bars(bars)

    async def save_live(self, states: Sequence[LiveState]) -> None:
        self._call("save_live")
        self.live.extend(states)

    async def refresh_stats(self, symbols: set[tuple[str, str]]) -> None:
        self._call("refresh_stats")

    async def maintain_partitions(self, today: date) -> None:
        self._call("maintain_partitions")


async def run(
    consumer: LogConsumer, store: FlakyStore, *, now: float = 200
) -> tuple[list[float], list[DeadLetter]]:
    """Runs the service until the consumer is out of polls."""
    clock = Clock(now)
    pauses: list[float] = []
    dead: list[DeadLetter] = []

    async def publish(letter: DeadLetter) -> None:
        dead.append(letter)

    async def sleep(seconds: float) -> None:
        pauses.append(seconds)

    service = AggregatorService(
        consumer=consumer,
        aggregator=Aggregator(store, clock=clock),
        store=store,
        publish=publish,
        clock=clock,
    )
    with pytest.raises(Done):
        await service.run(sleep=sleep, delay=lambda attempt: float(attempt))
    return pauses, dead


# the third trade moves the symbol far enough for the first minute to be written
def first_minute() -> list[Trade]:
    return [trade(1), trade(2), trade(70)]


async def test_failed_write_is_read_again_and_counted_once() -> None:
    consumer = LogConsumer(*first_minute(), batch=10, polls=6)
    store = FlakyStore()
    store.failures = {"save_bars": {1}}

    pauses, _ = await run(consumer, store)

    assert (store.bar().trade_count, store.bar().volume) == (2, Decimal(2))
    assert pauses == [0]


async def test_failure_in_the_middle_of_a_batch_loses_nothing() -> None:
    consumer = LogConsumer(trade(1), trade(2), trade(61), trade(130), batch=10, polls=6)
    store = FlakyStore()
    # the first minute is already in memory when loading the second one fails
    store.failures = {"load_bar": {2}}

    await run(consumer, store)

    assert store.bar(0).trade_count == 2
    assert store.bar(60).trade_count == 1


async def test_nothing_is_committed_by_the_failed_step() -> None:
    consumer = LogConsumer(*first_minute(), batch=10, polls=1)
    store = FlakyStore()
    store.failures = {"save_bars": {1}}

    await run(consumer, store)

    assert consumer.commits == []


async def test_consumer_goes_back_to_the_committed_offset() -> None:
    consumer = LogConsumer(trade(1), trade(70), trade(130), batch=2, polls=7)
    store = FlakyStore()
    # the first poll writes minute 0 and commits offset 1, the second one fails
    store.failures = {"save_bars": {2}}

    await run(consumer, store)

    assert consumer.rewinds == [(kafka.TRADES, 1)]
    assert store.bar(60).trade_count == 1


async def test_partition_without_a_commit_is_read_from_the_beginning() -> None:
    consumer = LogConsumer(*first_minute(), batch=10, polls=6)
    store = FlakyStore()
    store.failures = {"save_bars": {1}}

    await run(consumer, store)

    assert consumer.rewinds == [(kafka.TRADES, None)]


async def test_committed_offset_zero_is_still_rewound_to() -> None:
    consumer = LogConsumer(trade(1), trade(70), batch=1, polls=7)
    store = FlakyStore()
    # the first trade is only in memory after the first poll, so 0 gets committed
    store.failures = {"save_bars": {1}}

    await run(consumer, store)

    assert consumer.rewinds == [(kafka.TRADES, 0)]
    assert store.bar().trade_count == 1


async def test_every_assigned_partition_is_rewound() -> None:
    consumer = LogConsumer(*first_minute(), ticker(3), batch=10, polls=6)
    store = FlakyStore()
    store.failures = {"save_bars": {1}}

    await run(consumer, store)

    assert sorted(topic for topic, _ in consumer.rewinds) == [kafka.TICKERS, kafka.TRADES]
    assert store.bar().mark_close == Decimal("101")


@pytest.mark.parametrize(
    "method", ["maintain_partitions", "load_bar", "save_bars", "save_live", "refresh_stats"]
)
async def test_any_store_call_may_fail(method: str) -> None:
    consumer = LogConsumer(*first_minute(), ticker(3), batch=10, polls=6)
    store = FlakyStore()
    store.failures = {method: {1}}

    pauses, _ = await run(consumer, store)

    assert pauses == [0]
    assert store.bar().trade_count == 2
    assert store.live[-1].mark_price == Decimal("101")


async def test_pauses_grow_while_the_database_stays_down() -> None:
    consumer = LogConsumer(*first_minute(), batch=10, polls=12)
    store = FlakyStore()
    # the empty polls after each rewind must not count as a recovery
    store.failures = {"load_bar": {1, 2, 3}}

    pauses, _ = await run(consumer, store)

    assert pauses == [0, 1, 2]
    assert store.bar().trade_count == 2


async def test_pauses_start_over_after_a_recovery() -> None:
    consumer = LogConsumer(trade(1), trade(70), trade(130), trade(190), batch=2, polls=12)
    store = FlakyStore()
    # two failures, a successful write of minute 0, then one more failure
    store.failures = {"save_bars": {1, 2, 4}}

    pauses, _ = await run(consumer, store, now=260)

    assert pauses == [0, 1, 0]


async def test_other_errors_still_stop_the_service() -> None:
    consumer = LogConsumer(*first_minute(), batch=10, polls=6)
    store = FlakyStore()
    store.failures = {"save_bars": {1}}
    store.error = ValueError("a bug")

    with pytest.raises(ValueError, match="a bug"):
        await run(consumer, store)

    assert consumer.rewinds == []
