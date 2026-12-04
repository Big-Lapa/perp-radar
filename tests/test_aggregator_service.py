from collections.abc import Sequence
from datetime import date, datetime, timedelta
from typing import Any, NamedTuple

import pytest

from perp_radar.aggregator.bars import Bar, LiveState
from perp_radar.aggregator.consumer import AggregatorService, decode
from perp_radar.aggregator.engine import Aggregator
from perp_radar.events import DeadLetter, Liquidation, Ticker, Trade
from perp_radar.kafka import to_record
from tests.market import Clock, MemoryStore, at, liquidation, ticker, trade


class TopicPartition(NamedTuple):
    topic: str
    partition: int


class Message(NamedTuple):
    topic: str
    partition: int
    offset: int
    key: bytes | None
    value: bytes


def message(item: Trade | Ticker | Liquidation, offset: int = 0) -> Message:
    record = to_record(item)
    return Message(record.topic, 0, offset, record.key, record.value)


class FakeStore(MemoryStore):
    def __init__(self, calls: list[str]) -> None:
        super().__init__()
        self.calls = calls
        self.live: list[list[LiveState]] = []
        self.refreshed: list[set[tuple[str, str]]] = []
        self.maintained: list[date] = []

    async def save_bars(self, bars: Sequence[Bar]) -> None:
        await super().save_bars(bars)
        self.calls.append("save")

    async def save_live(self, states: Sequence[LiveState]) -> None:
        self.live.append(list(states))

    async def refresh_stats(self, symbols: set[tuple[str, str]]) -> None:
        self.refreshed.append(set(symbols))

    async def maintain_partitions(self, today: date) -> None:
        self.maintained.append(today)


class FakeConsumer:
    def __init__(self, calls: list[str]) -> None:
        self.calls = calls
        self.batches: list[list[Message]] = []
        self.commits: list[dict[Any, int]] = []

    async def getmany(self, *, timeout_ms: int) -> dict[TopicPartition, list[Message]]:
        batch = self.batches.pop(0) if self.batches else []
        grouped: dict[TopicPartition, list[Message]] = {}
        for item in batch:
            grouped.setdefault(TopicPartition(item.topic, item.partition), []).append(item)
        return grouped

    async def commit(self, offsets: dict[Any, int]) -> None:
        self.calls.append("commit")
        self.commits.append(dict(offsets))


class Harness:
    def __init__(self, now: float = 70) -> None:
        self.calls: list[str] = []
        self.clock = Clock(now)
        self.store = FakeStore(self.calls)
        self.consumer = FakeConsumer(self.calls)
        self.dead: list[DeadLetter] = []
        self.service = AggregatorService(
            consumer=self.consumer,
            aggregator=Aggregator(self.store, clock=self.clock),
            store=self.store,
            publish=self.publish,
            clock=self.clock,
            live_interval=timedelta(seconds=2),
        )

    async def publish(self, letter: DeadLetter) -> None:
        self.calls.append("dead letter")
        self.dead.append(letter)

    async def step(self, *batch: Message) -> None:
        self.consumer.batches.append(list(batch))
        await self.service.step()


@pytest.mark.parametrize("event", [trade(1), ticker(1), liquidation(1)])
def test_published_event_is_decoded_back(event: Trade | Ticker | Liquidation) -> None:
    assert decode(message(event), at(2)) == event


@pytest.mark.parametrize(
    ("topic", "key", "value", "exchange"),
    [
        ("md.trades", b"bybit:BTCUSDT", b"not json", "bybit"),
        ("md.trades", b"bybit:BTCUSDT", b'{"symbol": "BTCUSDT"}', "bybit"),
        ("md.tickers", b"binance:BTCUSDT", b"{}", "binance"),
        ("md.trades", None, b"{}", "unknown"),
        ("md.trades", b"\xff\xfe", b"\xff\xfe", "unknown"),
        ("md.other", b"bybit:BTCUSDT", b"{}", "bybit"),
    ],
)
def test_invalid_record_is_decoded_into_a_dead_letter(
    topic: str, key: bytes | None, value: bytes, exchange: str
) -> None:
    letter = decode(Message(topic, 0, 0, key, value), at(2))

    assert isinstance(letter, DeadLetter)
    assert (letter.stream, letter.exchange, letter.received_at) == (topic, exchange, at(2))
    assert letter.error
    assert letter.payload


async def test_offsets_are_committed_after_the_bars_are_written() -> None:
    harness = Harness()

    await harness.step(message(trade(1), 0), message(trade(66), 1))

    assert harness.calls == ["save", "commit"]
    assert harness.consumer.commits == [{("md.trades", 0): 1}]
    assert harness.store.bar(0).trade_count == 1


async def test_failed_write_commits_nothing() -> None:
    harness = Harness()
    harness.store.broken = True

    with pytest.raises(ConnectionError):
        await harness.step(message(trade(1), 0), message(trade(66), 1))

    assert harness.consumer.commits == []


async def test_invalid_record_is_dead_lettered_before_its_offset_is_committed() -> None:
    harness = Harness()

    await harness.step(Message("md.trades", 0, 0, b"bybit:BTCUSDT", b"garbage"))

    assert harness.calls == ["dead letter", "commit"]
    assert harness.dead[0].payload == "garbage"
    assert harness.consumer.commits == [{("md.trades", 0): 1}]


async def test_invalid_record_does_not_block_the_ones_after_it() -> None:
    harness = Harness()

    await harness.step(
        Message("md.trades", 0, 0, None, b"garbage"),
        message(trade(1), 1),
        message(trade(66), 2),
    )

    assert harness.store.bar(0).trade_count == 1


async def test_failed_dead_letter_commits_nothing() -> None:
    harness = Harness()

    async def broken(letter: DeadLetter) -> None:
        raise RuntimeError("kafka is down")

    harness.service = AggregatorService(
        consumer=harness.consumer,
        aggregator=Aggregator(harness.store, clock=harness.clock),
        store=harness.store,
        publish=broken,
        clock=harness.clock,
    )

    with pytest.raises(RuntimeError):
        await harness.step(Message("md.trades", 0, 0, None, b"garbage"))

    assert harness.consumer.commits == []


async def test_late_event_goes_to_the_dead_letter_topic() -> None:
    harness = Harness(now=7200)

    await harness.step(message(trade(7200), 0), message(trade(1), 1))

    assert [letter.error for letter in harness.dead] == ["late"]


async def test_empty_poll_does_not_commit_before_anything_was_read() -> None:
    harness = Harness()

    await harness.step()

    assert harness.consumer.commits == []


async def test_quiet_topics_let_the_clock_close_the_minute() -> None:
    harness = Harness(now=2)
    await harness.step(message(trade(1)))
    harness.clock.set(120)

    await harness.step()

    assert harness.store.bar(0).trade_count == 1


async def test_old_records_in_a_batch_mean_the_backlog_is_not_read_yet() -> None:
    harness = Harness(now=7200)

    await harness.step(message(trade(1)))

    assert harness.store.bars == {}


async def test_statistics_are_refreshed_for_written_symbols() -> None:
    harness = Harness()

    await harness.step(message(trade(1), 0), message(trade(66), 1))
    await harness.step()

    assert harness.store.refreshed == [{("bybit", "BTCUSDT")}]


async def test_live_state_is_written_at_most_once_per_interval() -> None:
    harness = Harness(now=1)
    await harness.step(message(ticker(1), 0))
    harness.clock.set(2)
    await harness.step(message(ticker(2, mark="102"), 1))

    assert len(harness.store.live) == 1

    harness.clock.set(3.5)
    await harness.step()

    assert [states[0].mark_price for states in harness.store.live] == [101, 102]


async def test_partitions_are_maintained_on_start_and_on_a_new_day() -> None:
    harness = Harness(now=0)
    await harness.step()
    await harness.step()

    assert harness.store.maintained == [datetime(2026, 1, 15).date()]

    harness.clock.set(86400)
    await harness.step()

    assert harness.store.maintained[-1] == datetime(2026, 1, 16).date()
