"""Builders and a fake store shared by the API tests."""

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

from perp_radar.api.queries import Candle, Order, ScreenerSort, StoreUnavailable, SymbolState
from perp_radar.api.timeframes import Timeframe

NOW = datetime(2026, 1, 15, 12, 34, 56, tzinfo=UTC)


def ago(seconds: float) -> datetime:
    return NOW - timedelta(seconds=seconds)


def symbol_state(**overrides: Any) -> SymbolState:
    values: dict[str, Any] = {
        "exchange": "bybit",
        "symbol": "BTCUSDT",
        "price": Decimal("96500.10"),
        "mark_price": Decimal("96501.00"),
        "index_price": Decimal("96480.50"),
        "basis": Decimal("0.000212478"),
        "funding_rate": Decimal("0.0001"),
        "open_interest": Decimal("52000.123"),
        "updated_at": ago(1),
        "basis_z": 2.5,
        "oi_change_1h": -0.03,
        "liq_long_1h_usd": Decimal("1500.5"),
        "liq_short_1h_usd": Decimal("0"),
        "stats_at": ago(60),
    }
    return SymbolState(**(values | overrides))


def candle(**overrides: Any) -> Candle:
    values: dict[str, Any] = {
        "ts": datetime(2026, 1, 15, 8, 0, tzinfo=UTC),
        "open": Decimal("96000.5"),
        "high": Decimal("97000"),
        "low": Decimal("95000"),
        "close": Decimal("96500.10"),
        "volume": Decimal("12.345"),
        "buy_volume": Decimal("7"),
        "sell_volume": Decimal("5.345"),
        "trade_count": 321,
        "liq_long_usd": Decimal("10"),
        "liq_short_usd": Decimal("0"),
        "mark_close": Decimal("96501"),
        "index_close": Decimal("96480.5"),
        "basis": Decimal("0.0002"),
        "funding_rate": Decimal("0.0001"),
        "open_interest": Decimal("52000"),
        "minutes": 197,
    }
    return Candle(**(values | overrides))


class FakeStore:
    def __init__(self) -> None:
        self.states: dict[tuple[str, str], SymbolState] = {}
        self.stored_candles: list[Candle] = []
        self.screened: list[SymbolState] = []
        self.updates: dict[str, datetime] = {}
        self.candle_calls: list[tuple[str, str, Timeframe, datetime, datetime]] = []
        self.screener_calls: list[dict[str, Any]] = []
        self.down = False

    def add(self, state: SymbolState) -> None:
        self.states[state.exchange, state.symbol] = state

    def _check(self) -> None:
        if self.down:
            raise StoreUnavailable("database is down")

    async def state(self, exchange: str, symbol: str) -> SymbolState | None:
        self._check()
        return self.states.get((exchange, symbol))

    async def candles(
        self, exchange: str, symbol: str, tf: Timeframe, start: datetime, end: datetime
    ) -> Sequence[Candle]:
        self._check()
        self.candle_calls.append((exchange, symbol, tf, start, end))
        return self.stored_candles

    async def screener(
        self,
        sort: ScreenerSort,
        order: Order,
        limit: int,
        exchange: str | None,
        fresh_after: datetime | None,
    ) -> Sequence[SymbolState]:
        self._check()
        self.screener_calls.append(
            {
                "sort": sort,
                "order": order,
                "limit": limit,
                "exchange": exchange,
                "fresh_after": fresh_after,
            }
        )
        return self.screened

    async def latest_updates(self) -> dict[str, datetime]:
        self._check()
        return self.updates
