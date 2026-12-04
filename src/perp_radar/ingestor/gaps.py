"""Finding holes in the data. Missing data is reported, not fetched again."""

from dataclasses import dataclass
from datetime import datetime, timedelta

from perp_radar.events import Trade


@dataclass(frozen=True)
class TradeGap:
    symbol: str
    first_missing: int
    last_missing: int

    @property
    def count(self) -> int:
        return self.last_missing - self.first_missing + 1


class TradeGaps:
    """Binance numbers aggregated trades consecutively, bybit uses random ids."""

    def __init__(self) -> None:
        self._last: dict[str, int] = {}

    def observe(self, trade: Trade) -> TradeGap | None:
        if trade.exchange != "binance":
            return None
        current = int(trade.trade_id)
        previous = self._last.get(trade.symbol)
        if previous is not None and current <= previous:
            return None
        self._last[trade.symbol] = current
        if previous is None or current == previous + 1:
            return None
        return TradeGap(trade.symbol, previous + 1, current - 1)


class OutageTracker:
    """Measures how long no data arrived around a lost connection."""

    def __init__(self) -> None:
        self._last_data: datetime | None = None
        self._lost = False

    def lost(self) -> None:
        self._lost = True

    def data(self, now: datetime) -> timedelta | None:
        outage = now - self._last_data if self._lost and self._last_data else None
        self._last_data = now
        self._lost = False
        return outage
