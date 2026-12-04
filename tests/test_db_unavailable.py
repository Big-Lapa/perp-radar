"""How the aggregator's database layer reports that postgres is gone."""

from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import date
from typing import Any

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from perp_radar.aggregator.bars import LiveState, apply, new_bar
from perp_radar.db import Database, StoreUnavailable
from tests.market import at, trade
from tests.test_db import URL, db, migrated

__all__ = ["db", "migrated"]

# nothing listens on port 1
UNREACHABLE = "postgresql+asyncpg://perp_radar:perp_radar@127.0.0.1:1/perp_radar_test"

BAR = apply(new_bar("bybit", "BTCUSDT", at(0)), trade(1), 0)
LIVE = LiveState("bybit", "BTCUSDT", 1, 1, 1, 0, 0, 1, at(1))

CALLS: dict[str, Callable[[Database], Awaitable[Any]]] = {
    "load_bar": lambda database: database.load_bar("bybit", "BTCUSDT", at(0)),
    "save_bars": lambda database: database.save_bars([BAR]),
    "save_live": lambda database: database.save_live([LIVE]),
    "refresh_stats": lambda database: database.refresh_stats({("bybit", "BTCUSDT")}),
    "maintain_partitions": lambda database: database.maintain_partitions(date(2026, 1, 15)),
}


@pytest.fixture
async def unreachable() -> AsyncIterator[Database]:
    database = Database(UNREACHABLE)
    yield database
    await database.close()


@pytest.mark.parametrize("method", CALLS)
async def test_unreachable_database_is_reported_as_unavailable(
    unreachable: Database, method: str
) -> None:
    with pytest.raises(StoreUnavailable):
        await CALLS[method](unreachable)


async def drop_other_connections() -> None:
    engine = create_async_engine(URL)
    async with engine.connect() as connection:
        await connection.execute(
            text(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                "WHERE datname = current_database() AND pid <> pg_backend_pid()"
            )
        )
    await engine.dispose()


async def test_connection_lost_while_idle_is_replaced_unnoticed(db: Database) -> None:
    await db.load_bar("bybit", "BTCUSDT", at(0))
    await drop_other_connections()

    assert await db.load_bar("bybit", "BTCUSDT", at(0)) is None
