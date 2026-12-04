"""EXPLAIN ANALYZE of the candles query against the database seed_perf.py fills.

uv run python tools/explain_bars.py --tf 4h --days 30
"""

import argparse
import asyncio
import statistics
from datetime import UTC, datetime, timedelta

from sqlalchemy import make_url, text
from sqlalchemy.ext.asyncio import create_async_engine

from perp_radar.api.queries import CANDLES, candle_params
from perp_radar.api.timeframes import Timeframe, resolve_range
from perp_radar.config import Settings


async def explain(url: str, tf: Timeframe, days: int, runs: int) -> None:
    now = datetime.now(UTC)
    start, end = resolve_range(tf, now - timedelta(days=days), now, now)
    params = candle_params("bybit", "BTCUSDT", tf, start, end)
    engine = create_async_engine(url)
    try:
        async with engine.connect() as connection:
            plan = text(f"EXPLAIN (ANALYZE, BUFFERS) {CANDLES.text}")
            # the first run only warms the cache
            await connection.execute(plan, params)
            print("\n".join((await connection.execute(plan, params)).scalars()))
            timed = text(f"EXPLAIN (ANALYZE, FORMAT JSON) {CANDLES.text}")
            times = []
            for _ in range(runs):
                [report] = (await connection.execute(timed, params)).scalar_one()
                times.append(report["Execution Time"])
    finally:
        await engine.dispose()
    print(f"\nexecution time over {runs} runs: median {statistics.median(times):.1f} ms,", end=" ")
    print(f"min {min(times):.1f} ms, max {max(times):.1f} ms")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--tf", type=Timeframe, default=Timeframe.H4)
    parser.add_argument("--days", type=int, default=30)
    parser.add_argument("--runs", type=int, default=10)
    args = parser.parse_args()
    url = make_url(Settings().database_url)
    perf = url.set(database=f"{url.database}_perf").render_as_string(hide_password=False)
    asyncio.run(explain(perf, args.tf, args.days, args.runs))


if __name__ == "__main__":
    main()
