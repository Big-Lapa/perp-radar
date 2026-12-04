"""Runs against the compose Postgres and is skipped when it is not there."""

from collections.abc import AsyncIterator
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any

import pytest
from sqlalchemy import insert, text
from sqlalchemy.ext.asyncio import create_async_engine

from perp_radar.aggregator.bars import Bar, apply, new_bar
from perp_radar.api.queries import Order, Queries, ScreenerSort, StoreUnavailable
from perp_radar.api.timeframes import Timeframe
from perp_radar.db import Database, symbol_state
from tests.market import at, liquidation, ticker, trade
from tests.test_db import URL, migrated

__all__ = ["migrated"]

HOUR = 3600
# 12:00 UTC, the base of at(), is a boundary of both 1h and 4h
DAY = timedelta(days=1)


async def execute(statement: Any, rows: list[dict[str, Any]] | None = None) -> None:
    engine = create_async_engine(URL)
    async with engine.begin() as connection:
        await connection.execute(statement, rows)
    await engine.dispose()


@pytest.fixture
async def clean(migrated: None) -> None:
    await execute(text("TRUNCATE bars_1m, symbol_state"))


@pytest.fixture
async def queries(clean: None) -> AsyncIterator[Queries]:
    queries = Queries(URL)
    yield queries
    await queries.close()


@pytest.fixture
async def db(clean: None) -> AsyncIterator[Database]:
    database = Database(URL)
    yield database
    await database.close()


def minute(
    seconds: float,
    *prices: str,
    mark: str | None = None,
    open_interest: str = "1000",
    liquidated: str | None = None,
    symbol: str = "BTCUSDT",
) -> Bar:
    bar = new_bar("bybit", symbol, at(seconds))
    for offset, price in enumerate(prices):
        bar = apply(bar, trade(seconds + offset + 1, price, "2", symbol=symbol), offset)
    if mark:
        quote = ticker(
            seconds + 30, mark=mark, index="100", open_interest=open_interest, symbol=symbol
        )
        bar = apply(bar, quote, 0)
    if liquidated:
        closed = liquidation(seconds + 40, "short", price="1", qty=liquidated, symbol=symbol)
        bar = apply(bar, closed, 0)
    return bar


async def candles(
    queries: Queries,
    tf: Timeframe,
    start: float = 0,
    end: float = 4 * HOUR,
    symbol: str = "BTCUSDT",
) -> list[Any]:
    return list(await queries.candles("bybit", symbol, tf, at(start), at(end)))


async def test_minute_candles_are_the_stored_bars(db: Database, queries: Queries) -> None:
    bar = minute(0, "100", "103", mark="101", liquidated="5")
    await db.save_bars([bar])

    [candle] = await candles(queries, Timeframe.M1)

    assert candle.ts == bar.ts
    assert (candle.open, candle.high, candle.low, candle.close) == (100, 103, 100, 103)
    assert (candle.volume, candle.buy_volume, candle.sell_volume) == (4, 4, 0)
    assert (candle.trade_count, candle.liq_short_usd, candle.liq_long_usd) == (2, 5, 0)
    assert (candle.mark_close, candle.index_close, candle.basis) == (101, 100, bar.basis)
    assert (candle.funding_rate, candle.open_interest) == (Decimal("0.0001"), 1000)
    assert candle.minutes == 1


async def test_an_hour_is_built_from_its_minutes(db: Database, queries: Queries) -> None:
    await db.save_bars(
        [
            minute(0, "100", "110", mark="101", liquidated="1"),
            minute(60, "90", "95", mark="102", liquidated="2"),
            minute(120, "105", "99", mark="103", open_interest="1200"),
        ]
    )

    [candle] = await candles(queries, Timeframe.H1)

    assert candle.ts == at(0)
    assert (candle.open, candle.high, candle.low, candle.close) == (100, 110, 90, 99)
    assert (candle.volume, candle.trade_count, candle.liq_short_usd) == (12, 6, 3)
    assert isinstance(candle.trade_count, int)
    assert (candle.mark_close, candle.open_interest) == (103, 1200)
    assert candle.minutes == 3


async def test_minutes_without_trades_or_ticker_do_not_blank_the_candle(
    db: Database, queries: Queries
) -> None:
    await db.save_bars(
        [
            minute(0, liquidated="1"),
            minute(60, "100", "101", mark="101"),
            minute(120, liquidated="1"),
        ]
    )

    [candle] = await candles(queries, Timeframe.H1)

    assert (candle.open, candle.close, candle.mark_close) == (100, 101, 101)
    assert candle.open_interest == 1000
    assert candle.minutes == 3


async def test_interval_with_only_liquidations_has_no_prices(
    db: Database, queries: Queries
) -> None:
    await db.save_bars([minute(0, liquidated="9")])

    [candle] = await candles(queries, Timeframe.H4)

    assert (candle.open, candle.high, candle.low, candle.close) == (None, None, None, None)
    assert (candle.mark_close, candle.basis) == (None, None)
    assert (candle.volume, candle.liq_short_usd) == (0, 9)


async def test_four_hour_intervals_start_on_utc_boundaries(db: Database, queries: Queries) -> None:
    await db.save_bars([minute(-60, "1"), minute(0, "2"), minute(4 * HOUR - 60, "3")])

    result = await candles(queries, Timeframe.H4, start=-4 * HOUR)

    assert [(c.ts, c.open, c.close, c.minutes) for c in result] == [
        (at(-4 * HOUR), 1, 1, 1),
        (at(0), 2, 3, 2),
    ]


async def test_candles_are_ordered_and_empty_intervals_are_left_out(
    db: Database, queries: Queries
) -> None:
    await db.save_bars([minute(2 * HOUR, "3"), minute(0, "1")])

    result = await candles(queries, Timeframe.H1)

    assert [c.ts for c in result] == [at(0), at(2 * HOUR)]


async def test_range_includes_the_start_and_excludes_the_end(
    db: Database, queries: Queries
) -> None:
    await db.save_bars([minute(seconds, "1") for seconds in (-60, 0, 60, 120)])

    result = await candles(queries, Timeframe.M1, start=0, end=120)

    assert [c.ts for c in result] == [at(0), at(60)]


async def test_candles_belong_to_one_symbol(db: Database, queries: Queries) -> None:
    await db.save_bars([minute(0, "1"), minute(0, "500", symbol="ETHUSDT")])

    [candle] = await candles(queries, Timeframe.H1)

    assert candle.high == 1
    assert await queries.candles("binance", "BTCUSDT", Timeframe.H1, at(0), at(HOUR)) == []


async def test_a_range_may_span_several_days(db: Database, queries: Queries) -> None:
    day = DAY.total_seconds()
    await db.save_bars([minute(-day, "1"), minute(0, "2"), minute(day, "3")])

    result = await candles(queries, Timeframe.H4, start=-day, end=day + 4 * HOUR)

    assert [c.close for c in result] == [1, 2, 3]


def row(symbol: str, **values: Any) -> dict[str, Any]:
    defaults: dict[str, Any] = {
        "exchange": "bybit",
        "symbol": symbol,
        "price": Decimal("1"),
        "mark_price": Decimal("1"),
        "index_price": Decimal("1"),
        "basis": Decimal("0"),
        "funding_rate": None,
        "open_interest": Decimal("1"),
        "updated_at": at(0),
        "basis_z": None,
        "oi_change_1h": None,
        "liq_long_1h_usd": None,
        "liq_short_1h_usd": None,
        "stats_at": at(0),
    }
    return defaults | values


async def store_states(*rows: dict[str, Any]) -> None:
    await execute(insert(symbol_state), list(rows))


async def screen(
    queries: Queries,
    sort: ScreenerSort = ScreenerSort.BASIS_Z,
    order: Order = Order.ABS,
    limit: int = 20,
    exchange: str | None = None,
    fresh_after: datetime | None = None,
) -> list[str]:
    result = await queries.screener(sort, order, limit, exchange, fresh_after)
    return [state.symbol for state in result]


@pytest.mark.parametrize(
    ("order", "expected"),
    [
        (Order.ABS, ["DOWN", "UP", "MILD", "NONE"]),
        (Order.DESC, ["UP", "MILD", "DOWN", "NONE"]),
        (Order.ASC, ["DOWN", "MILD", "UP", "NONE"]),
    ],
)
async def test_screener_order_keeps_unknown_values_last(
    queries: Queries, order: Order, expected: list[str]
) -> None:
    await store_states(
        row("MILD", basis_z=-1.0),
        row("NONE"),
        row("UP", basis_z=2.8),
        row("DOWN", basis_z=-3.1),
    )

    assert await screen(queries, order=order) == expected


@pytest.mark.parametrize(
    ("sort", "column"),
    [
        (ScreenerSort.BASIS_Z, "basis_z"),
        (ScreenerSort.FUNDING, "funding_rate"),
        (ScreenerSort.OI_CHANGE, "oi_change_1h"),
    ],
)
async def test_screener_sorts_by_the_requested_metric(
    queries: Queries, sort: ScreenerSort, column: str
) -> None:
    await store_states(row("SMALL", **{column: 0.001}), row("BIG", **{column: -0.5}))

    assert await screen(queries, sort=sort) == ["BIG", "SMALL"]


async def test_liquidations_are_sorted_by_both_sides_together(queries: Queries) -> None:
    await store_states(
        row("ONE_SIDE", liq_long_1h_usd=Decimal("70"), liq_short_1h_usd=Decimal("0")),
        row("BOTH", liq_long_1h_usd=Decimal("50"), liq_short_1h_usd=Decimal("40")),
        row("NONE"),
    )

    assert await screen(queries, sort=ScreenerSort.LIQ_1H) == ["BOTH", "ONE_SIDE", "NONE"]


async def test_screener_limit_and_exchange_filter(queries: Queries) -> None:
    await store_states(
        row("A", basis_z=3.0),
        row("B", basis_z=2.0),
        row("C", basis_z=9.0, exchange="binance"),
    )

    assert await screen(queries, limit=1) == ["C"]
    assert await screen(queries, exchange="bybit") == ["A", "B"]


async def test_equal_values_come_in_a_stable_order(queries: Queries) -> None:
    await store_states(row("B", basis_z=1.0), row("C", basis_z=-1.0), row("A", basis_z=1.0))

    assert await screen(queries) == ["A", "B", "C"]


async def test_screener_can_leave_out_old_rows(queries: Queries) -> None:
    await store_states(
        row("OLD", basis_z=9.0, updated_at=at(-1)),
        row("EDGE", basis_z=2.0, updated_at=at(0)),
        row("NEVER", basis_z=8.0, updated_at=None),
    )

    assert await screen(queries, fresh_after=at(0)) == ["EDGE"]
    assert await screen(queries) == ["OLD", "NEVER", "EDGE"]


async def test_state_is_read_as_stored(queries: Queries) -> None:
    await store_states(
        row("BTCUSDT", price=Decimal("96500.123456789"), basis_z=1.5, updated_at=at(5))
    )

    state = await queries.state("bybit", "BTCUSDT")

    assert state is not None
    assert (state.price, state.basis_z, state.updated_at) == (
        Decimal("96500.123456789"),
        1.5,
        at(5),
    )


async def test_unknown_symbol_has_no_state(queries: Queries) -> None:
    assert await queries.state("bybit", "BTCUSDT") is None


async def test_latest_update_of_every_exchange(queries: Queries) -> None:
    await store_states(
        row("A", updated_at=at(1)),
        row("B", updated_at=at(9)),
        row("C", updated_at=None, exchange="binance"),
    )

    assert await queries.latest_updates() == {"bybit": at(9)}


async def test_unreachable_database_is_reported_as_unavailable() -> None:
    # nothing listens on port 1, so this one needs no database at all
    queries = Queries("postgresql+asyncpg://nobody:nothing@127.0.0.1:1/none")

    with pytest.raises(StoreUnavailable):
        await queries.state("bybit", "BTCUSDT")

    await queries.close()
