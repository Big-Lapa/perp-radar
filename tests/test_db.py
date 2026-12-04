"""Runs against the compose Postgres and is skipped when it is not there.

With REQUIRE_POSTGRES=1, as in CI, a missing Postgres fails the run instead.
"""

import asyncio
import os
import statistics
from collections.abc import AsyncIterator
from datetime import timedelta
from decimal import Decimal
from typing import Any, NoReturn

import asyncpg
import pytest
from sqlalchemy import make_url, text
from sqlalchemy.ext.asyncio import create_async_engine

from perp_radar.aggregator.bars import Bar, LiveState, apply, new_bar
from perp_radar.db import Database, upgrade
from tests.market import MINUTE, at, liquidation, ticker, trade

URL = os.environ.get(
    "TEST_DATABASE_URL",
    "postgresql+asyncpg://perp_radar:perp_radar@localhost:5432/perp_radar_test",
)


async def recreate_database() -> None:
    url = make_url(URL)
    name = url.database or ""
    # the database is dropped, so never accept anything but a throwaway one
    assert name.endswith("_test"), "TEST_DATABASE_URL must point to a *_test database"
    server = url.set(drivername="postgresql", database="postgres")
    connection = await asyncpg.connect(server.render_as_string(hide_password=False), timeout=3)
    try:
        await connection.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
        await connection.execute(f'CREATE DATABASE "{name}"')
    finally:
        await connection.close()


def postgres_unavailable(error: OSError) -> NoReturn:
    # a pipeline that skips these would stay green without checking any of the sql
    if os.environ.get("REQUIRE_POSTGRES") == "1":
        pytest.fail(f"REQUIRE_POSTGRES is set, but postgres is not reachable: {error}")
    pytest.skip(f"postgres is not running: {error}")


@pytest.fixture(scope="module")
def migrated() -> None:
    try:
        asyncio.run(recreate_database())
    except OSError as error:
        postgres_unavailable(error)
    upgrade(URL)


@pytest.fixture
async def db(migrated: None) -> AsyncIterator[Database]:
    engine = create_async_engine(URL)
    async with engine.begin() as connection:
        await connection.execute(text("TRUNCATE bars_1m, symbol_state"))
    await engine.dispose()
    database = Database(URL, retention_days=90)
    yield database
    await database.close()


async def state_row(symbol: str = "BTCUSDT") -> dict[str, Any]:
    engine = create_async_engine(URL)
    async with engine.connect() as connection:
        result = await connection.execute(
            text("SELECT * FROM symbol_state WHERE symbol = :symbol"), {"symbol": symbol}
        )
        row = dict(result.mappings().one())
    await engine.dispose()
    return row


def full_bar(seconds: float = 0, symbol: str = "BTCUSDT") -> Bar:
    bar = new_bar("bybit", symbol, at(seconds))
    bar = apply(bar, trade(seconds + 1, "96500.123456789", "0.000001", symbol=symbol), 10)
    bar = apply(bar, ticker(seconds + 2, mark="101", index="99", symbol=symbol), 20)
    return apply(bar, liquidation(seconds + 3, symbol=symbol), 30)


def market_bar(
    seconds: float, mark: str = "100", open_interest: str = "1000", liquidated: str | None = None
) -> Bar:
    bar = new_bar("bybit", "BTCUSDT", at(seconds))
    bar = apply(bar, ticker(seconds + 1, mark=mark, open_interest=open_interest), 0)
    if liquidated:
        bar = apply(bar, liquidation(seconds + 2, "short", price="1", qty=liquidated), 0)
    return bar


def live(seconds: float, price: str) -> LiveState:
    return LiveState(
        exchange="bybit",
        symbol="BTCUSDT",
        price=Decimal(price),
        mark_price=Decimal("101"),
        index_price=Decimal("100"),
        basis=Decimal("0.01"),
        funding_rate=Decimal("0.0001"),
        open_interest=Decimal("5000"),
        updated_at=at(seconds),
    )


async def test_bar_is_read_back_exactly(db: Database) -> None:
    bar = full_bar()

    await db.save_bars([bar])

    assert await db.load_bar("bybit", "BTCUSDT", MINUTE) == bar


async def test_empty_prices_are_read_back_as_none(db: Database) -> None:
    bar = apply(new_bar("bybit", "BTCUSDT", MINUTE), liquidation(1), 0)

    await db.save_bars([bar])

    assert await db.load_bar("bybit", "BTCUSDT", MINUTE) == bar


async def test_missing_bar_is_none(db: Database) -> None:
    assert await db.load_bar("bybit", "BTCUSDT", MINUTE) is None


async def test_saving_again_overwrites_instead_of_adding(db: Database) -> None:
    bar = full_bar()
    await db.save_bars([bar])
    updated = apply(bar, trade(30, "97000"), 11)

    await db.save_bars([updated])
    await db.save_bars([updated])

    assert await db.load_bar("bybit", "BTCUSDT", MINUTE) == updated


async def test_a_batch_is_written_entirely_or_not_at_all(db: Database) -> None:
    # postgres refuses a NUL byte in text
    broken = new_bar("bybit", "BAD\x00", MINUTE)

    with pytest.raises(Exception):  # noqa: B017
        await db.save_bars([full_bar(), broken])

    assert await db.load_bar("bybit", "BTCUSDT", MINUTE) is None


async def test_bars_of_any_day_get_their_partition(db: Database) -> None:
    bars = [full_bar(-3 * 86400), full_bar(0), full_bar(86400)]

    await db.save_bars(bars)

    days = {bar.ts.date() for bar in bars}
    assert days <= set(await db.list_partitions())


async def test_maintenance_creates_days_ahead_and_drops_expired_ones(db: Database) -> None:
    today = MINUTE.date()
    await db.save_bars([full_bar(-91 * 86400), full_bar(-90 * 86400)])

    await db.maintain_partitions(today)
    await db.maintain_partitions(today)

    partitions = set(await db.list_partitions())
    assert {today + timedelta(days=n) for n in range(3)} <= partitions
    assert today - timedelta(days=90) in partitions
    assert today - timedelta(days=91) not in partitions


async def test_live_state_is_inserted_and_updated(db: Database) -> None:
    await db.save_live([live(1, "100")])
    await db.save_live([live(2, "101")])

    row = await state_row()

    assert (row["price"], row["updated_at"]) == (101, at(2))


async def test_replayed_live_state_does_not_roll_the_symbol_back(db: Database) -> None:
    await db.save_live([live(10, "100")])

    await db.save_live([live(5, "90")])

    assert (await state_row())["price"] == 100


async def test_basis_zscore_uses_the_last_day_of_bars(db: Database) -> None:
    marks = ["100.1", "99.9"] * 30 + ["101"]
    bars = [market_bar(60 * n, mark=mark) for n, mark in enumerate(marks)]
    # more than a day old, must not take part
    bars.append(market_bar(-86400, mark="200"))
    await db.save_bars(bars)

    await db.refresh_stats({("bybit", "BTCUSDT")})

    values = [(float(mark) - 100) / 100 for mark in marks]
    expected = (values[-1] - statistics.mean(values)) / statistics.stdev(values)
    assert (await state_row())["basis_z"] == pytest.approx(expected)


@pytest.mark.parametrize(("count", "known"), [(59, False), (60, True)])
async def test_zscore_needs_enough_history(db: Database, count: int, known: bool) -> None:
    await db.save_bars([market_bar(60 * n, mark=str(100 + n % 2)) for n in range(count)])

    await db.refresh_stats({("bybit", "BTCUSDT")})

    assert ((await state_row())["basis_z"] is not None) is known


async def test_zscore_of_a_flat_basis_is_unknown(db: Database) -> None:
    await db.save_bars([market_bar(60 * n) for n in range(70)])

    await db.refresh_stats({("bybit", "BTCUSDT")})

    assert (await state_row())["basis_z"] is None


async def test_open_interest_change_and_liquidations_over_an_hour(db: Database) -> None:
    await db.save_bars(
        [
            market_bar(0, open_interest="1000", liquidated="7"),
            market_bar(60, open_interest="900", liquidated="5"),
            market_bar(3600, open_interest="1100", liquidated="3"),
        ]
    )

    await db.refresh_stats({("bybit", "BTCUSDT")})

    row = await state_row()
    assert row["oi_change_1h"] == pytest.approx(0.1)
    # the bar exactly an hour old is outside the window
    assert row["liq_short_1h_usd"] == 8
    assert row["liq_long_1h_usd"] == 0


async def test_open_interest_change_is_unknown_without_an_hour_of_history(db: Database) -> None:
    await db.save_bars([market_bar(0), market_bar(1800)])

    await db.refresh_stats({("bybit", "BTCUSDT")})

    assert (await state_row())["oi_change_1h"] is None


async def test_statistics_and_live_fields_do_not_overwrite_each_other(db: Database) -> None:
    await db.save_live([live(1, "123")])
    await db.save_bars([market_bar(0, liquidated="4")])
    await db.refresh_stats({("bybit", "BTCUSDT")})
    await db.save_live([live(2, "124")])

    row = await state_row()

    assert (row["price"], row["liq_short_1h_usd"]) == (124, 4)
