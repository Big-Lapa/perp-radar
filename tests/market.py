"""Builders and fakes shared by the aggregator tests."""

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from itertools import count
from typing import Any

from perp_radar.aggregator.bars import Bar
from perp_radar.events import Liquidation, Ticker, Trade

MINUTE = datetime(2026, 1, 15, 12, 0, tzinfo=UTC)
_ids = count()


def at(seconds: float) -> datetime:
    return MINUTE + timedelta(seconds=seconds)


def _common(seconds: float, symbol: str) -> dict[str, Any]:
    return {
        "exchange": "bybit",
        "symbol": symbol,
        "event_time": at(seconds),
        "received_at": at(seconds),
        "event_id": f"test:{next(_ids)}",
    }


def trade(
    seconds: float,
    price: str = "100",
    qty: str = "1",
    side: str = "buy",
    symbol: str = "BTCUSDT",
) -> Trade:
    return Trade(
        **_common(seconds, symbol),
        price=Decimal(price),
        qty=Decimal(qty),
        side=side,
        trade_id=str(next(_ids)),
    )


def ticker(
    seconds: float,
    mark: str = "101",
    index: str = "100",
    last: str = "100.5",
    funding: str = "0.0001",
    open_interest: str = "5000",
    symbol: str = "BTCUSDT",
) -> Ticker:
    return Ticker(
        **_common(seconds, symbol),
        mark_price=Decimal(mark),
        index_price=Decimal(index),
        last_price=Decimal(last),
        funding_rate=Decimal(funding),
        next_funding_time=at(3600),
        open_interest=Decimal(open_interest),
    )


def liquidation(
    seconds: float,
    side: str = "long",
    price: str = "100",
    qty: str = "2",
    symbol: str = "BTCUSDT",
) -> Liquidation:
    return Liquidation(
        **_common(seconds, symbol), side=side, price=Decimal(price), qty=Decimal(qty)
    )


class Clock:
    def __init__(self, seconds: float = 60) -> None:
        self.now = at(seconds)

    def __call__(self) -> datetime:
        return self.now

    def set(self, seconds: float) -> None:
        self.now = at(seconds)


class MemoryStore:
    def __init__(self) -> None:
        self.bars: dict[tuple[str, str, datetime], Bar] = {}
        self.writes: list[list[Bar]] = []
        self.broken = False

    async def load_bar(self, exchange: str, symbol: str, ts: datetime) -> Bar | None:
        return self.bars.get((exchange, symbol, ts))

    async def save_bars(self, bars: Sequence[Bar]) -> None:
        if self.broken:
            raise ConnectionError("database is down")
        self.writes.append(list(bars))
        for bar in bars:
            self.bars[bar.exchange, bar.symbol, bar.ts] = bar

    def bar(self, seconds: float = 0, symbol: str = "BTCUSDT") -> Bar:
        return self.bars["bybit", symbol, at(seconds)]
