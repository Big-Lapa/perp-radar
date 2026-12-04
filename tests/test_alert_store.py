"""Runs against the compose Postgres and is skipped when it is not there."""

import json
from collections.abc import AsyncIterator
from decimal import Decimal
from typing import Any
from uuid import UUID

import pytest
from sqlalchemy import insert, text
from sqlalchemy.ext.asyncio import create_async_engine

from perp_radar.aggregator.bars import apply, new_bar
from perp_radar.alerts.store import Alerts
from perp_radar.db import Database, StoreUnavailable, symbol_state
from perp_radar.events import Alert
from tests.alerting import alert
from tests.market import MINUTE, at, liquidation, ticker
from tests.test_db import URL, migrated

__all__ = ["migrated"]

# the real outbox is emptied within the same transaction, so a trigger keeps a copy
_SPY = (
    "DROP TABLE IF EXISTS outbox_seen",
    "CREATE TABLE outbox_seen (LIKE outbox)",
    """
    CREATE OR REPLACE FUNCTION remember_outbox() RETURNS trigger LANGUAGE plpgsql AS
    $$ BEGIN INSERT INTO outbox_seen VALUES (NEW.*); RETURN NEW; END $$
    """,
    "DROP TRIGGER IF EXISTS spy ON outbox",
    "CREATE TRIGGER spy AFTER INSERT ON outbox FOR EACH ROW EXECUTE FUNCTION remember_outbox()",
)


async def execute(*statements: str) -> None:
    engine = create_async_engine(URL)
    async with engine.begin() as connection:
        for statement in statements:
            await connection.execute(text(statement))
    await engine.dispose()


async def rows(query: str) -> list[dict[str, Any]]:
    engine = create_async_engine(URL)
    async with engine.connect() as connection:
        result = [dict(row) for row in (await connection.execute(text(query))).mappings()]
    await engine.dispose()
    return result


@pytest.fixture
async def store(migrated: None) -> AsyncIterator[Alerts]:
    await execute("TRUNCATE alerts, outbox, bars_1m, symbol_state", *_SPY)
    alerts = Alerts(URL)
    yield alerts
    await alerts.close()
    await execute("DROP TRIGGER IF EXISTS spy ON outbox", "DROP TABLE IF EXISTS outbox_seen")


async def test_alert_is_stored_and_passed_through_the_outbox(store: Alerts) -> None:
    original = alert("liquidations")

    await store.save([original])

    [saved] = await rows("SELECT id, rule, exchange, symbol, ts, created_at FROM alerts")
    assert (saved["id"], saved["rule"], saved["symbol"], saved["ts"]) == (
        original.id,
        "liquidations",
        "BTCUSDT",
        MINUTE,
    )
    assert saved["created_at"] is not None
    [sent] = await rows(
        "SELECT id, aggregatetype, aggregateid, type, payload::text AS payload FROM outbox_seen"
    )
    assert (sent["id"], sent["aggregatetype"], sent["aggregateid"], sent["type"]) == (
        original.id,
        "alerts",
        "bybit:BTCUSDT",
        "liquidations",
    )
    assert Alert.model_validate(json.loads(sent["payload"])) == original
    assert await rows("SELECT * FROM outbox") == []


async def test_nothing_is_stored_when_the_outbox_refuses(store: Alerts) -> None:
    await execute(
        """
        CREATE OR REPLACE FUNCTION refuse_outbox() RETURNS trigger LANGUAGE plpgsql AS
        $$ BEGIN RAISE EXCEPTION 'refused'; END $$
        """,
        "CREATE TRIGGER refuse BEFORE INSERT ON outbox "
        "FOR EACH ROW EXECUTE FUNCTION refuse_outbox()",
    )
    try:
        with pytest.raises(StoreUnavailable):
            await store.save([alert()])
    finally:
        await execute("DROP TRIGGER refuse ON outbox")

    assert await rows("SELECT * FROM alerts") == []


async def test_saving_nothing_is_allowed(store: Alerts) -> None:
    await store.save([])

    assert await rows("SELECT * FROM alerts") == []


async def test_last_firing_of_every_rule_of_a_symbol(store: Alerts) -> None:
    await store.save(
        [
            alert("funding", id=UUID(int=1), ts=at(0)),
            alert("funding", id=UUID(int=2), ts=at(600)),
            alert("basis", id=UUID(int=3), ts=at(60)),
            alert("basis", id=UUID(int=4), ts=at(900), symbol="ETHUSDT"),
            alert("basis", id=UUID(int=5), ts=at(900), exchange="binance"),
        ]
    )

    assert await store.last_fired("bybit", "BTCUSDT") == {"funding": at(600), "basis": at(60)}
    assert await store.last_fired("bybit", "SOLUSDT") == {}


async def test_history_is_the_minutes_after_since_up_to_until(store: Alerts) -> None:
    bars = []
    for seconds in (-60, 0, 60, 120):
        bar = new_bar("bybit", "BTCUSDT", at(seconds))
        bar = apply(bar, ticker(seconds + 1, mark="101", open_interest="7"), 0)
        bar = apply(bar, liquidation(seconds + 2, "short", price="1", qty="3"), 0)
        bars.append(bar)
    database = Database(URL)
    await database.save_bars(bars)
    await database.close()

    result = await store.history("bybit", "BTCUSDT", at(-60), at(60))

    assert [m.ts for m in result] == [at(0), at(60)]
    first = result[0]
    assert (first.basis, first.funding_rate, first.open_interest) == (
        Decimal("0.01"),
        Decimal("0.0001"),
        7,
    )
    assert (first.liq_long_usd, first.liq_short_usd) == (0, 3)


async def test_stats_of_symbols_that_have_them(store: Alerts) -> None:
    engine = create_async_engine(URL)
    async with engine.begin() as connection:
        await connection.execute(
            insert(symbol_state),
            [
                {"exchange": "bybit", "symbol": "BTCUSDT", "basis_z": 1.5, "stats_at": at(0)},
                {"exchange": "bybit", "symbol": "NEW", "basis_z": None, "stats_at": None},
            ],
        )
    await engine.dispose()

    [stats] = await store.stats()

    assert (stats.exchange, stats.symbol, stats.stats_at, stats.basis_z) == (
        "bybit",
        "BTCUSDT",
        at(0),
        1.5,
    )


async def test_unreachable_database_is_reported_as_unavailable() -> None:
    store = Alerts("postgresql+asyncpg://nobody:nothing@127.0.0.1:1/none")

    with pytest.raises(StoreUnavailable):
        await store.stats()

    await store.close()
