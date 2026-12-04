"""Read side of the database, as the API sees it."""

from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, fields
from datetime import datetime
from decimal import Decimal
from enum import StrEnum
from typing import Any, Protocol

import asyncpg
from sqlalchemy import ColumnElement, func, select, text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncConnection, create_async_engine

from perp_radar.api.timeframes import ORIGIN, Timeframe
from perp_radar.db import symbol_state

_CONNECT_TIMEOUT = 5
_QUERY_TIMEOUT = 10
# asyncpg lets some of its own errors and plain socket errors through unwrapped
_DATABASE_ERRORS = (SQLAlchemyError, asyncpg.PostgresError, asyncpg.InterfaceError, OSError)


class StoreUnavailable(Exception):
    pass


@dataclass(frozen=True)
class SymbolState:
    exchange: str
    symbol: str
    price: Decimal | None
    mark_price: Decimal | None
    index_price: Decimal | None
    basis: Decimal | None
    funding_rate: Decimal | None
    open_interest: Decimal | None
    updated_at: datetime | None
    basis_z: float | None
    oi_change_1h: float | None
    liq_long_1h_usd: Decimal | None
    liq_short_1h_usd: Decimal | None
    stats_at: datetime | None


@dataclass(frozen=True)
class Candle:
    ts: datetime
    open: Decimal | None
    high: Decimal | None
    low: Decimal | None
    close: Decimal | None
    volume: Decimal
    buy_volume: Decimal
    sell_volume: Decimal
    trade_count: int
    liq_long_usd: Decimal
    liq_short_usd: Decimal
    mark_close: Decimal | None
    index_close: Decimal | None
    basis: Decimal | None
    funding_rate: Decimal | None
    open_interest: Decimal | None
    # how many one minute bars went in, so holes and the running interval show
    minutes: int


class ScreenerSort(StrEnum):
    BASIS_Z = "basis_z"
    FUNDING = "funding"
    OI_CHANGE = "oi_change"
    LIQ_1H = "liq_1h"


class Order(StrEnum):
    ABS = "abs"
    DESC = "desc"
    ASC = "asc"


class Store(Protocol):
    async def state(self, exchange: str, symbol: str) -> SymbolState | None: ...

    async def candles(
        self, exchange: str, symbol: str, tf: Timeframe, start: datetime, end: datetime
    ) -> Sequence[Candle]: ...

    async def screener(
        self,
        sort: ScreenerSort,
        order: Order,
        limit: int,
        exchange: str | None,
        fresh_after: datetime | None,
    ) -> Sequence[SymbolState]: ...

    async def latest_updates(self) -> dict[str, datetime]: ...


def _first(column: str) -> str:
    return f"(array_agg({column} ORDER BY ts) FILTER (WHERE {column} IS NOT NULL))[1] AS {column}"


def _last(column: str) -> str:
    return (
        f"(array_agg({column} ORDER BY ts DESC) FILTER (WHERE {column} IS NOT NULL))[1] AS {column}"
    )


CANDLES = text(
    f"""
    SELECT
        date_bin(CAST(:step AS interval), ts, CAST(:origin AS timestamptz)) AS bucket,
        {_first("open")},
        max(high) AS high,
        min(low) AS low,
        {_last("close")},
        sum(volume) AS volume,
        sum(buy_volume) AS buy_volume,
        sum(sell_volume) AS sell_volume,
        CAST(sum(trade_count) AS bigint) AS trade_count,
        sum(liq_long_usd) AS liq_long_usd,
        sum(liq_short_usd) AS liq_short_usd,
        {_last("mark_close")},
        {_last("index_close")},
        {_last("basis")},
        {_last("funding_rate")},
        {_last("open_interest")},
        count(*) AS minutes
    FROM bars_1m
    WHERE exchange = :exchange AND symbol = :symbol AND ts >= :start AND ts < :end
    GROUP BY bucket
    ORDER BY bucket
    """
)

_CANDLE_FIELDS = [f.name for f in fields(Candle) if f.name != "ts"]
_STATE_FIELDS = [f.name for f in fields(SymbolState)]

_METRICS: dict[ScreenerSort, ColumnElement[Any]] = {
    ScreenerSort.BASIS_Z: symbol_state.c.basis_z,
    ScreenerSort.FUNDING: symbol_state.c.funding_rate,
    ScreenerSort.OI_CHANGE: symbol_state.c.oi_change_1h,
    ScreenerSort.LIQ_1H: symbol_state.c.liq_long_1h_usd + symbol_state.c.liq_short_1h_usd,
}


def candle_params(
    exchange: str, symbol: str, tf: Timeframe, start: datetime, end: datetime
) -> dict[str, object]:
    return {
        "step": tf.duration,
        "origin": ORIGIN,
        "exchange": exchange,
        "symbol": symbol,
        "start": start,
        "end": end,
    }


class Queries:
    def __init__(self, url: str) -> None:
        self._engine = create_async_engine(
            url,
            # a restarted postgres must not cost the first request after it
            pool_pre_ping=True,
            connect_args={"timeout": _CONNECT_TIMEOUT, "command_timeout": _QUERY_TIMEOUT},
        )

    async def close(self) -> None:
        await self._engine.dispose()

    async def state(self, exchange: str, symbol: str) -> SymbolState | None:
        query = select(symbol_state).where(
            symbol_state.c.exchange == exchange, symbol_state.c.symbol == symbol
        )
        async with self._connect() as connection:
            row = (await connection.execute(query)).mappings().one_or_none()
        return None if row is None else SymbolState(**{name: row[name] for name in _STATE_FIELDS})

    async def candles(
        self, exchange: str, symbol: str, tf: Timeframe, start: datetime, end: datetime
    ) -> list[Candle]:
        params = candle_params(exchange, symbol, tf, start, end)
        async with self._connect() as connection:
            rows = (await connection.execute(CANDLES, params)).mappings().all()
        return [
            Candle(ts=row["bucket"], **{name: row[name] for name in _CANDLE_FIELDS}) for row in rows
        ]

    async def screener(
        self,
        sort: ScreenerSort,
        order: Order,
        limit: int,
        exchange: str | None,
        fresh_after: datetime | None,
    ) -> list[SymbolState]:
        metric = _METRICS[sort]
        ranked = {
            Order.ABS: func.abs(metric).desc(),
            Order.DESC: metric.desc(),
            Order.ASC: metric.asc(),
        }[order]
        # one row per exchange and symbol, small enough to sort without an index
        query = (
            select(symbol_state)
            .order_by(ranked.nulls_last(), symbol_state.c.exchange, symbol_state.c.symbol)
            .limit(limit)
        )
        if exchange is not None:
            query = query.where(symbol_state.c.exchange == exchange)
        if fresh_after is not None:
            query = query.where(symbol_state.c.updated_at >= fresh_after)
        async with self._connect() as connection:
            rows = (await connection.execute(query)).mappings().all()
        return [SymbolState(**{name: row[name] for name in _STATE_FIELDS}) for row in rows]

    async def latest_updates(self) -> dict[str, datetime]:
        query = (
            select(symbol_state.c.exchange, func.max(symbol_state.c.updated_at))
            .where(symbol_state.c.updated_at.is_not(None))
            .group_by(symbol_state.c.exchange)
        )
        async with self._connect() as connection:
            rows = (await connection.execute(query)).all()
        return {exchange: updated for exchange, updated in rows}

    @asynccontextmanager
    async def _connect(self) -> AsyncIterator[AsyncConnection]:
        try:
            async with self._engine.connect() as connection:
                yield connection
        except _DATABASE_ERRORS as error:
            raise StoreUnavailable(repr(error)) from error
