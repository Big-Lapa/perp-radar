"""Fills a separate database with synthetic bars, for measuring queries.

    uv run python tools/seed_perf.py

The database named <DATABASE_URL name>_perf is dropped and created again.
"""

import argparse
import asyncio
from datetime import UTC, date, datetime, timedelta

import asyncpg
from sqlalchemy import make_url, text
from sqlalchemy.ext.asyncio import create_async_engine

from perp_radar.config import Settings
from perp_radar.db import Database, upgrade

EXCHANGES = ["bybit", "binance"]

# written minute by minute across all series, so rows of one symbol end up
# spread over the table the way the aggregator leaves them
_BARS = text(
    """
    INSERT INTO bars_1m (
        exchange, symbol, ts, open, high, low, close, volume, buy_volume, sell_volume,
        trade_count, liq_long_usd, liq_short_usd, mark_close, index_close, basis,
        funding_rate, open_interest, first_trade_at, last_trade_at, ticker_at,
        trades_offset, tickers_offset, liq_offset
    )
    SELECT
        e.exchange, s.symbol, m.ts,
        round((100 + random())::numeric, 4),
        round((101 + random())::numeric, 4),
        round((99 + random())::numeric, 4),
        round((100 + random())::numeric, 4),
        round((random() * 1000)::numeric, 3),
        round((random() * 500)::numeric, 3),
        round((random() * 500)::numeric, 3),
        (random() * 500)::bigint,
        CASE WHEN random() < 0.05 THEN round((random() * 10000)::numeric, 2) ELSE 0 END,
        CASE WHEN random() < 0.05 THEN round((random() * 10000)::numeric, 2) ELSE 0 END,
        round((100 + random())::numeric, 4),
        round((100 + random())::numeric, 4),
        round((random() - 0.5)::numeric, 12) / 997,
        round(((random() - 0.5) / 1000)::numeric, 8),
        round((random() * 100000)::numeric, 3),
        m.ts + interval '1 second', m.ts + interval '59 seconds', m.ts + interval '59 seconds',
        1000000, 1000000, 1000000
    FROM generate_series(
        CAST(:start AS timestamptz),
        CAST(:end AS timestamptz) - interval '1 minute',
        interval '1 minute'
    ) AS m(ts)
    CROSS JOIN unnest(CAST(:exchanges AS text[])) AS e(exchange)
    CROSS JOIN unnest(CAST(:symbols AS text[])) AS s(symbol)
    ORDER BY m.ts, e.exchange, s.symbol
    """
)

_STATES = text(
    """
    INSERT INTO symbol_state
    SELECT
        e.exchange, s.symbol, 100, 100, 100, (random() - 0.5) / 1000,
        (random() - 0.5) / 1000, random() * 100000, CAST(:now AS timestamptz),
        (random() - 0.5) * 8, (random() - 0.5) / 5, random() * 100000, random() * 100000,
        CAST(:now AS timestamptz)
    FROM unnest(CAST(:exchanges AS text[])) AS e(exchange)
    CROSS JOIN unnest(CAST(:symbols AS text[])) AS s(symbol)
    """
)


def perf_url(url: str) -> str:
    parsed = make_url(url)
    return parsed.set(database=f"{parsed.database}_perf").render_as_string(hide_password=False)


def symbol_names(count: int) -> list[str]:
    return ["BTCUSDT"] + [f"SYM{n:03}USDT" for n in range(1, count)]


async def recreate(url: str) -> None:
    parsed = make_url(url)
    name = parsed.database or ""
    server = parsed.set(drivername="postgresql", database="postgres")
    connection = await asyncpg.connect(server.render_as_string(hide_password=False))
    try:
        await connection.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
        await connection.execute(f'CREATE DATABASE "{name}"')
    finally:
        await connection.close()


async def fill(url: str, symbols: list[str], days: int) -> None:
    now = datetime.now(UTC).replace(second=0, microsecond=0)
    start = now - timedelta(days=days)
    database = Database(url, retention_days=days + 1)
    engine = create_async_engine(url)
    try:
        day: date = start.date()
        while day <= now.date():
            await database.maintain_partitions(day)
            lower = max(start, datetime(day.year, day.month, day.day, tzinfo=UTC))
            upper = min(now, datetime(day.year, day.month, day.day, tzinfo=UTC) + timedelta(days=1))
            if lower < upper:
                async with engine.begin() as connection:
                    result = await connection.execute(
                        _BARS,
                        {"start": lower, "end": upper, "exchanges": EXCHANGES, "symbols": symbols},
                    )
                print(f"{day}: {result.rowcount} bars")
            day += timedelta(days=1)
        async with engine.begin() as connection:
            await connection.execute(
                _STATES, {"now": now, "exchanges": EXCHANGES, "symbols": symbols}
            )
        # sets the visibility map too, which index only scans depend on
        async with engine.connect() as connection:
            autocommit = await connection.execution_options(isolation_level="AUTOCOMMIT")
            await autocommit.execute(text("VACUUM ANALYZE"))
    finally:
        await engine.dispose()
        await database.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0] if __doc__ else None)
    parser.add_argument("--symbols", type=int, default=50)
    parser.add_argument("--days", type=int, default=30)
    args = parser.parse_args()
    url = perf_url(Settings().database_url)
    asyncio.run(recreate(url))
    upgrade(url)
    asyncio.run(fill(url, symbol_names(args.symbols), args.days))


if __name__ == "__main__":
    main()
