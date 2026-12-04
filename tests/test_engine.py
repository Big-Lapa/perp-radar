from datetime import timedelta
from decimal import Decimal

import pytest

from perp_radar.aggregator.engine import Aggregator, Source
from perp_radar.events import DeadLetter, Liquidation, Ticker, Trade
from tests.market import Clock, MemoryStore, at, liquidation, ticker, trade

Event = Trade | Ticker | Liquidation
TOPICS = {Trade: "md.trades", Ticker: "md.tickers", Liquidation: "md.liquidations"}


class Feed:
    """Gives every event the next offset of its topic partition."""

    def __init__(self, *events: Event) -> None:
        self.records: list[tuple[Event, Source]] = []
        self._next: dict[str, int] = {}
        self.add(*events)

    def add(self, *events: Event) -> list[tuple[Event, Source]]:
        added = []
        for event in events:
            topic = TOPICS[type(event)]
            offset = self._next.get(topic, 0)
            self._next[topic] = offset + 1
            added.append((event, Source(topic, 0, offset)))
        self.records += added
        return added


def make(store: MemoryStore, clock: Clock | None = None) -> Aggregator:
    return Aggregator(
        store,
        clock=clock or Clock(),
        grace=timedelta(seconds=5),
        idle_after=timedelta(seconds=30),
        late_after=timedelta(hours=1),
        retention=timedelta(days=90),
    )


async def consume(aggregator: Aggregator, records: list[tuple[Event, Source]]) -> list[DeadLetter]:
    results = [await aggregator.add(event, source) for event, source in records]
    return [r for r in results if r is not None]


async def test_minute_stays_open_during_the_grace_period() -> None:
    store = MemoryStore()
    aggregator = make(store)
    await consume(aggregator, Feed(trade(1), trade(64.9)).records)

    assert await aggregator.flush(caught_up=False) == []
    assert store.bars == {}


async def test_minute_closes_once_event_time_passes_the_grace_period() -> None:
    store = MemoryStore()
    aggregator = make(store)
    await consume(aggregator, Feed(trade(1, "100"), trade(30, "101"), trade(65, "102")).records)

    [saved] = await aggregator.flush(caught_up=False)

    assert saved.ts == at(0)
    assert (saved.open, saved.close, saved.trade_count) == (100, 101, 2)
    assert store.bar(0) == saved


async def test_any_stream_of_the_symbol_moves_its_time_forward() -> None:
    aggregator = make(MemoryStore())
    await consume(aggregator, Feed(trade(1), ticker(66)).records)

    assert [bar.ts for bar in await aggregator.flush(caught_up=False)] == [at(0)]


async def test_symbols_close_independently() -> None:
    aggregator = make(MemoryStore())
    await consume(aggregator, Feed(trade(1), trade(1, symbol="ETHUSDT"), trade(70)).records)

    assert [bar.symbol for bar in await aggregator.flush(caught_up=False)] == ["BTCUSDT"]


async def test_closed_bar_is_written_only_once() -> None:
    store = MemoryStore()
    aggregator = make(store)
    await consume(aggregator, Feed(trade(1), trade(70)).records)

    await aggregator.flush(caught_up=False)

    assert await aggregator.flush(caught_up=False) == []
    assert len(store.writes) == 1


@pytest.mark.parametrize(("now", "closed"), [(89, False), (91, True)])
async def test_quiet_symbol_closes_by_the_clock_once_caught_up(now: float, closed: bool) -> None:
    clock = Clock(1)
    aggregator = make(MemoryStore(), clock)
    await consume(aggregator, Feed(trade(1)).records)
    clock.set(now)

    assert bool(await aggregator.flush(caught_up=True)) is closed


async def test_clock_does_not_close_minutes_while_reading_a_backlog() -> None:
    aggregator = make(MemoryStore(), Clock(7200))
    await consume(aggregator, Feed(trade(1)).records)

    assert await aggregator.flush(caught_up=False) == []


async def test_late_event_is_merged_into_the_written_bar() -> None:
    store = MemoryStore()
    aggregator = make(store)
    feed = Feed(trade(10, "100"), trade(70))
    await consume(aggregator, feed.records)
    await aggregator.flush(caught_up=False)

    dead = await consume(aggregator, feed.add(trade(50, "120")))
    await aggregator.flush(caught_up=False)

    assert dead == []
    assert (store.bar(0).trade_count, store.bar(0).close) == (2, 120)


async def test_event_for_a_minute_without_a_bar_creates_it() -> None:
    store = MemoryStore()
    aggregator = make(store)
    feed = Feed(trade(600))

    await consume(aggregator, feed.records + feed.add(liquidation(1)))
    await aggregator.flush(caught_up=False)

    assert store.bar(0).liq_long_usd == 200


# the minute ends at 12:01, so the limit is reached once its stream is past 13:01
@pytest.mark.parametrize(("stream_time", "is_late"), [(3600, False), (3700, True)])
async def test_event_far_behind_its_stream_is_dead_lettered(
    stream_time: float, is_late: bool
) -> None:
    store = MemoryStore()
    clock = Clock(stream_time)
    aggregator = make(store, clock)
    feed = Feed(trade(stream_time))
    await consume(aggregator, feed.records)
    late = trade(1)

    dead = await consume(aggregator, feed.add(late))
    await aggregator.flush(caught_up=False)

    assert bool(dead) is is_late
    assert (("bybit", "BTCUSDT", at(0)) in store.bars) is not is_late
    if is_late:
        [letter] = dead
        assert (letter.error, letter.stream, letter.exchange) == ("late", "md.trades", "bybit")
        assert Trade.model_validate_json(letter.payload) == late


# during a backlog one topic can be hours ahead of another without anything being late
async def test_a_stream_that_runs_ahead_does_not_make_the_others_late() -> None:
    store = MemoryStore()
    aggregator = make(store, Clock(20_000))
    feed = Feed(ticker(18_000), trade(1), trade(2))

    dead = await consume(aggregator, feed.records)
    await aggregator.flush(caught_up=False)

    assert dead == []
    assert store.bar(0).trade_count == 2


async def test_event_older_than_retention_is_dead_lettered() -> None:
    aggregator = make(MemoryStore(), Clock(91 * 86400))

    [letter] = await consume(aggregator, Feed(trade(1)).records)

    assert letter.error == "late"


async def test_replayed_event_of_a_written_bar_is_ignored() -> None:
    store = MemoryStore()
    feed = Feed(trade(1), trade(70))
    first = make(store)
    await consume(first, feed.records)
    await first.flush(caught_up=False)

    restarted = make(store)
    dead = await consume(restarted, feed.records[:1])

    assert dead == []
    assert await restarted.flush(caught_up=True) == []
    assert store.bar(0).trade_count == 1


async def test_replayed_event_is_ignored_even_when_it_looks_late() -> None:
    store = MemoryStore()
    feed = Feed(trade(1), trade(7200))
    first = make(store, Clock(7200))
    await consume(first, feed.records)
    await first.flush(caught_up=False)

    assert await consume(first, feed.records[:1]) == []


async def test_nothing_to_commit_before_any_event() -> None:
    assert make(MemoryStore()).commit_offsets() == {}


async def test_commit_waits_for_the_oldest_unwritten_event() -> None:
    aggregator = make(MemoryStore())
    # offsets 0 and 1 belong to the first minute, 2 to the next one
    feed = Feed(trade(1), trade(2), trade(61))
    await consume(aggregator, feed.records)

    assert aggregator.commit_offsets() == {("md.trades", 0): 0}

    await consume(aggregator, feed.add(trade(65)))
    await aggregator.flush(caught_up=False)

    assert aggregator.commit_offsets() == {("md.trades", 0): 2}


async def test_commit_is_held_back_by_another_symbol_in_the_partition() -> None:
    aggregator = make(MemoryStore())
    await consume(aggregator, Feed(trade(1, symbol="ETHUSDT"), trade(1), trade(70)).records)

    await aggregator.flush(caught_up=False)

    assert aggregator.commit_offsets() == {("md.trades", 0): 0}


async def test_everything_written_commits_past_the_last_event() -> None:
    clock = Clock(1)
    aggregator = make(MemoryStore(), clock)
    await consume(aggregator, Feed(trade(1), ticker(2)).records)
    clock.set(120)

    await aggregator.flush(caught_up=True)

    assert aggregator.commit_offsets() == {("md.trades", 0): 1, ("md.tickers", 0): 1}


async def test_late_merge_holds_the_commit_until_it_is_written() -> None:
    clock = Clock(1)
    aggregator = make(MemoryStore(), clock)
    feed = Feed(trade(1), trade(70))
    await consume(aggregator, feed.records)
    clock.set(200)
    await aggregator.flush(caught_up=True)

    await consume(aggregator, feed.add(trade(2)))

    assert aggregator.commit_offsets() == {("md.trades", 0): 2}
    await aggregator.flush(caught_up=False)
    assert aggregator.commit_offsets() == {("md.trades", 0): 3}


async def test_dead_lettered_and_skipped_records_do_not_hold_the_commit() -> None:
    aggregator = make(MemoryStore(), Clock(91 * 86400))
    await consume(aggregator, Feed(trade(1)).records)
    aggregator.skip(Source("md.trades", 0, 1))

    assert aggregator.commit_offsets() == {("md.trades", 0): 2}


async def test_failed_write_keeps_the_bar_and_the_offsets() -> None:
    store = MemoryStore()
    aggregator = make(store)
    await consume(aggregator, Feed(trade(1), trade(70)).records)
    store.broken = True

    with pytest.raises(ConnectionError):
        await aggregator.flush(caught_up=False)

    assert aggregator.commit_offsets() == {("md.trades", 0): 0}
    store.broken = False
    assert len(await aggregator.flush(caught_up=False)) == 1


async def test_reset_forgets_unwritten_state() -> None:
    store = MemoryStore()
    aggregator = make(store)
    await consume(aggregator, Feed(trade(1), ticker(2)).records)

    aggregator.reset()

    assert aggregator.commit_offsets() == {}
    assert aggregator.take_live() == []
    assert await aggregator.flush(caught_up=True) == []


def history() -> Feed:
    events: list[Event] = []
    for second in range(0, 300, 7):
        symbol = "BTCUSDT" if second % 2 else "ETHUSDT"
        events.append(trade(second, price=str(100 + second % 13), qty="0.1", symbol=symbol))
        events.append(ticker(second + 1, mark=str(101 + second % 5), symbol=symbol))
        if second % 3 == 0:
            events.append(liquidation(second + 2, symbol=symbol))
    # arrives long after its minute was written
    events.append(trade(15, price="500", symbol="BTCUSDT"))
    return Feed(*events)


async def run_with_flushes(aggregator: Aggregator, records: list[tuple[Event, Source]]) -> None:
    for number, (event, source) in enumerate(records, start=1):
        await aggregator.add(event, source)
        if number % 4 == 0:
            await aggregator.flush(caught_up=False)


@pytest.mark.parametrize("crash_after", [1, 10, 37, 60, 90])
@pytest.mark.parametrize("commit_reached_kafka", [True, False])
async def test_restart_after_a_crash_gives_the_same_bars(
    crash_after: int, commit_reached_kafka: bool
) -> None:
    feed = history()
    clock = Clock(400)
    expected = MemoryStore()
    uninterrupted = make(expected, clock)
    await run_with_flushes(uninterrupted, feed.records)
    await uninterrupted.flush(caught_up=True)

    store = MemoryStore()
    first = make(store, clock)
    await run_with_flushes(first, feed.records[:crash_after])
    # without the commit kafka replays everything from the very beginning
    committed = first.commit_offsets() if commit_reached_kafka else {}
    replay = [
        (event, source)
        for event, source in feed.records
        if source.offset >= committed.get((source.topic, source.partition), 0)
    ]
    second = make(store, clock)
    await run_with_flushes(second, replay)
    await second.flush(caught_up=True)

    assert store.bars == expected.bars


async def test_live_state_comes_from_the_latest_ticker() -> None:
    aggregator = make(MemoryStore())
    await consume(aggregator, Feed(ticker(1), ticker(2, mark="103", last="102")).records)

    [state] = aggregator.take_live()

    assert (state.exchange, state.symbol) == ("bybit", "BTCUSDT")
    assert state.price == 102
    assert (state.mark_price, state.index_price) == (103, 100)
    assert state.basis == Decimal("0.03")
    assert state.funding_rate == Decimal("0.0001")
    assert state.open_interest == 5000
    assert state.updated_at == at(2)


async def test_live_state_is_returned_only_when_it_changed() -> None:
    aggregator = make(MemoryStore())
    feed = Feed(ticker(10))
    await consume(aggregator, feed.records)
    aggregator.take_live()

    assert aggregator.take_live() == []
    await consume(aggregator, feed.add(trade(11), ticker(5, mark="200")))
    assert aggregator.take_live() == []
    await consume(aggregator, feed.add(ticker(12)))
    assert len(aggregator.take_live()) == 1
