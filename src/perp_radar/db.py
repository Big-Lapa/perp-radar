from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from dataclasses import asdict, fields
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path

import asyncpg
from alembic import command
from alembic.config import Config
from sqlalchemy import (
    BigInteger,
    Column,
    DateTime,
    Double,
    MetaData,
    Numeric,
    Table,
    Text,
    Uuid,
    func,
    or_,
    select,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, insert
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncConnection, create_async_engine

from perp_radar.aggregator.bars import Bar, LiveState

_MIGRATIONS = Path(__file__).resolve().parents[2] / "migrations"
_PARTITION_PREFIX = "bars_1m_"
_DAYS_AHEAD = 2
_MIN_ZSCORE_SAMPLES = 60
# how far past the hour mark an older bar may be and still serve as "an hour ago"
_OI_TOLERANCE = timedelta(minutes=5)
CONNECT_ARGS = {"timeout": 5, "command_timeout": 10}
# a backlog is written in large batches, which must not be cut off and retried for ever
_WRITE_CONNECT_ARGS = CONNECT_ARGS | {"command_timeout": 60}
# asyncpg lets some of its own errors and plain socket errors through unwrapped
_DATABASE_ERRORS = (SQLAlchemyError, asyncpg.PostgresError, asyncpg.InterfaceError, OSError)

metadata = MetaData()
_TIMESTAMP = DateTime(timezone=True)

bars = Table(
    "bars_1m",
    metadata,
    Column("exchange", Text, primary_key=True),
    Column("symbol", Text, primary_key=True),
    Column("ts", _TIMESTAMP, primary_key=True),
    Column("open", Numeric),
    Column("high", Numeric),
    Column("low", Numeric),
    Column("close", Numeric),
    Column("volume", Numeric, nullable=False),
    Column("buy_volume", Numeric, nullable=False),
    Column("sell_volume", Numeric, nullable=False),
    Column("trade_count", BigInteger, nullable=False),
    Column("liq_long_usd", Numeric, nullable=False),
    Column("liq_short_usd", Numeric, nullable=False),
    Column("mark_close", Numeric),
    Column("index_close", Numeric),
    Column("basis", Numeric),
    Column("funding_rate", Numeric),
    Column("open_interest", Numeric),
    Column("first_trade_at", _TIMESTAMP),
    Column("last_trade_at", _TIMESTAMP),
    Column("ticker_at", _TIMESTAMP),
    Column("trades_offset", BigInteger),
    Column("tickers_offset", BigInteger),
    Column("liq_offset", BigInteger),
)

symbol_state = Table(
    "symbol_state",
    metadata,
    Column("exchange", Text, primary_key=True),
    Column("symbol", Text, primary_key=True),
    Column("price", Numeric),
    Column("mark_price", Numeric),
    Column("index_price", Numeric),
    Column("basis", Numeric),
    Column("funding_rate", Numeric),
    Column("open_interest", Numeric),
    Column("updated_at", _TIMESTAMP),
    Column("basis_z", Double),
    Column("oi_change_1h", Double),
    Column("liq_long_1h_usd", Numeric),
    Column("liq_short_1h_usd", Numeric),
    Column("stats_at", _TIMESTAMP),
)

alerts = Table(
    "alerts",
    metadata,
    Column("id", Uuid, primary_key=True),
    Column("rule", Text, nullable=False),
    Column("exchange", Text, nullable=False),
    Column("symbol", Text, nullable=False),
    Column("ts", _TIMESTAMP, nullable=False),
    Column("readings", JSONB, nullable=False),
    Column("created_at", _TIMESTAMP, nullable=False, server_default=func.now()),
)

# the column names are the ones the debezium event router expects
outbox = Table(
    "outbox",
    metadata,
    Column("id", Uuid, primary_key=True),
    Column("aggregatetype", Text, nullable=False),
    Column("aggregateid", Text, nullable=False),
    Column("type", Text, nullable=False),
    Column("payload", JSONB, nullable=False),
)

_BAR_FIELDS = [f.name for f in fields(Bar)]

_STATS = text(
    """
    WITH day AS (
        SELECT ts, basis, open_interest, liq_long_usd, liq_short_usd
        FROM bars_1m
        WHERE exchange = :exchange AND symbol = :symbol
          AND ts > :day_start AND ts <= :latest
    ),
    hour_ago AS (
        SELECT open_interest FROM day
        WHERE ts <= :hour_start AND ts >= :oldest_accepted AND open_interest IS NOT NULL
        ORDER BY ts DESC LIMIT 1
    ),
    current AS (
        SELECT
            (SELECT basis FROM day WHERE basis IS NOT NULL ORDER BY ts DESC LIMIT 1) AS basis,
            (SELECT open_interest FROM day WHERE open_interest IS NOT NULL
             ORDER BY ts DESC LIMIT 1) AS open_interest
    ),
    totals AS (
        SELECT
            count(basis) AS samples,
            avg(basis) AS mean,
            stddev_samp(basis) AS deviation,
            coalesce(sum(liq_long_usd) FILTER (WHERE ts > :hour_start), 0) AS liq_long,
            coalesce(sum(liq_short_usd) FILTER (WHERE ts > :hour_start), 0) AS liq_short
        FROM day
    )
    INSERT INTO symbol_state (
        exchange, symbol, basis_z, oi_change_1h, liq_long_1h_usd, liq_short_1h_usd, stats_at
    )
    SELECT
        :exchange,
        :symbol,
        CASE WHEN totals.samples >= :min_samples
             THEN (current.basis - totals.mean) / nullif(totals.deviation, 0) END,
        current.open_interest / nullif((SELECT open_interest FROM hour_ago), 0) - 1,
        totals.liq_long,
        totals.liq_short,
        :latest
    FROM totals, current
    ON CONFLICT (exchange, symbol) DO UPDATE SET
        basis_z = excluded.basis_z,
        oi_change_1h = excluded.oi_change_1h,
        liq_long_1h_usd = excluded.liq_long_1h_usd,
        liq_short_1h_usd = excluded.liq_short_1h_usd,
        stats_at = excluded.stats_at
    """
)

_PARTITIONS = text(
    """
    SELECT child.relname
    FROM pg_inherits
    JOIN pg_class child ON child.oid = pg_inherits.inhrelid
    WHERE pg_inherits.inhparent = 'bars_1m'::regclass
    """
)


class StoreUnavailable(Exception):
    pass


@asynccontextmanager
async def database_errors() -> AsyncIterator[None]:
    try:
        yield
    except _DATABASE_ERRORS as error:
        raise StoreUnavailable(repr(error)) from error


def upgrade(url: str) -> None:
    """Applies migrations. Starts its own event loop, so call it outside one."""
    config = Config()
    config.set_main_option("script_location", str(_MIGRATIONS))
    config.set_main_option("sqlalchemy.url", url.replace("%", "%%"))
    command.upgrade(config, "head")


class Database:
    """The aggregator's tables. A database that fails is reported as StoreUnavailable."""

    def __init__(self, url: str, *, retention_days: int = 90) -> None:
        self._engine = create_async_engine(
            url, pool_pre_ping=True, connect_args=_WRITE_CONNECT_ARGS
        )
        self._retention = timedelta(days=retention_days)
        self._partitions: set[date] = set()

    async def close(self) -> None:
        await self._engine.dispose()

    async def load_bar(self, exchange: str, symbol: str, ts: datetime) -> Bar | None:
        query = select(bars).where(
            bars.c.exchange == exchange, bars.c.symbol == symbol, bars.c.ts == ts
        )
        async with database_errors(), self._engine.connect() as connection:
            row = (await connection.execute(query)).mappings().one_or_none()
        return None if row is None else Bar(**{name: row[name] for name in _BAR_FIELDS})

    async def save_bars(self, items: Sequence[Bar]) -> None:
        """Overwrites whole bars in one transaction."""
        if not items:
            return
        statement = insert(bars)
        statement = statement.on_conflict_do_update(
            index_elements=list(bars.primary_key),
            set_={c.name: statement.excluded[c.name] for c in bars.c if not c.primary_key},
        )
        async with database_errors():
            await self._create_partitions({bar.ts.astimezone(UTC).date() for bar in items})
            async with self._engine.begin() as connection:
                await connection.execute(statement, [asdict(bar) for bar in items])

    async def save_live(self, states: Sequence[LiveState]) -> None:
        if not states:
            return
        statement = insert(symbol_state)
        live_columns = [f.name for f in fields(LiveState) if f.name not in ("exchange", "symbol")]
        statement = statement.on_conflict_do_update(
            index_elements=list(symbol_state.primary_key),
            set_={name: statement.excluded[name] for name in live_columns},
            # a replayed topic must not roll the snapshot back
            where=or_(
                symbol_state.c.updated_at.is_(None),
                symbol_state.c.updated_at <= statement.excluded.updated_at,
            ),
        )
        async with database_errors(), self._engine.begin() as connection:
            await connection.execute(statement, [asdict(state) for state in states])

    async def refresh_stats(self, symbols: set[tuple[str, str]]) -> None:
        """Recalculates windowed statistics as of the newest bar of every symbol."""
        async with database_errors(), self._engine.begin() as connection:
            for exchange, symbol in sorted(symbols):
                latest = await connection.scalar(
                    select(func.max(bars.c.ts)).where(
                        bars.c.exchange == exchange, bars.c.symbol == symbol
                    )
                )
                if latest is None:
                    continue
                hour_start = latest - timedelta(hours=1)
                await connection.execute(
                    _STATS,
                    {
                        "exchange": exchange,
                        "symbol": symbol,
                        "latest": latest,
                        "day_start": latest - timedelta(hours=24),
                        "hour_start": hour_start,
                        "oldest_accepted": hour_start - _OI_TOLERANCE,
                        "min_samples": _MIN_ZSCORE_SAMPLES,
                    },
                )

    async def list_partitions(self) -> list[date]:
        async with database_errors(), self._engine.connect() as connection:
            return await _list_partitions(connection)

    async def maintain_partitions(self, today: date) -> None:
        async with database_errors():
            await self._create_partitions(
                {today + timedelta(days=n) for n in range(_DAYS_AHEAD + 1)}
            )
            async with self._engine.begin() as connection:
                for day in await _list_partitions(connection):
                    if day < today - self._retention:
                        await connection.execute(text(f"DROP TABLE {_partition_name(day)}"))
                        self._partitions.discard(day)

    async def _create_partitions(self, days: set[date]) -> None:
        missing = sorted(days - self._partitions)
        if not missing:
            return
        async with self._engine.begin() as connection:
            for day in missing:
                start = datetime.combine(day, time(), UTC)
                end = start + timedelta(days=1)
                # DDL takes no bind parameters; both values come from date objects
                await connection.execute(
                    text(
                        f"CREATE TABLE IF NOT EXISTS {_partition_name(day)} PARTITION OF bars_1m "
                        f"FOR VALUES FROM ('{start.isoformat()}') TO ('{end.isoformat()}')"
                    )
                )
        self._partitions.update(missing)


def _partition_name(day: date) -> str:
    return f"{_PARTITION_PREFIX}{day:%Y%m%d}"


async def _list_partitions(connection: AsyncConnection) -> list[date]:
    names = (await connection.execute(_PARTITIONS)).scalars()
    return sorted(
        datetime.strptime(name.removeprefix(_PARTITION_PREFIX), "%Y%m%d").date() for name in names
    )
