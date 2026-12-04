"""Building one minute bars out of events. No I/O here."""

from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal

from perp_radar.events import Liquidation, Ticker, Trade

MINUTE = timedelta(minutes=1)
_ZERO = Decimal(0)


@dataclass(frozen=True, slots=True)
class Bar:
    exchange: str
    symbol: str
    ts: datetime
    open: Decimal | None = None
    high: Decimal | None = None
    low: Decimal | None = None
    close: Decimal | None = None
    volume: Decimal = _ZERO
    buy_volume: Decimal = _ZERO
    sell_volume: Decimal = _ZERO
    trade_count: int = 0
    liq_long_usd: Decimal = _ZERO
    liq_short_usd: Decimal = _ZERO
    mark_close: Decimal | None = None
    index_close: Decimal | None = None
    basis: Decimal | None = None
    funding_rate: Decimal | None = None
    open_interest: Decimal | None = None
    # event times behind open, close and the ticker fields, needed to merge late events
    first_trade_at: datetime | None = None
    last_trade_at: datetime | None = None
    ticker_at: datetime | None = None
    # last offset of every stream already counted in this bar
    trades_offset: int | None = None
    tickers_offset: int | None = None
    liq_offset: int | None = None


@dataclass(frozen=True, slots=True)
class LiveState:
    exchange: str
    symbol: str
    price: Decimal
    mark_price: Decimal
    index_price: Decimal
    basis: Decimal
    funding_rate: Decimal
    open_interest: Decimal
    updated_at: datetime


def minute_of(moment: datetime) -> datetime:
    return moment.astimezone(UTC).replace(second=0, microsecond=0)


def basis_of(mark: Decimal, index: Decimal) -> Decimal:
    return (mark - index) / index


def new_bar(exchange: str, symbol: str, ts: datetime) -> Bar:
    return Bar(exchange=exchange, symbol=symbol, ts=ts)


def apply(bar: Bar, event: Trade | Ticker | Liquidation, offset: int) -> Bar:
    """Returns the bar with the event counted in.

    An offset that the bar has already seen returns the very same object, which
    makes replaying a topic harmless.
    """
    if (event.exchange, event.symbol, minute_of(event.event_time)) != (
        bar.exchange,
        bar.symbol,
        bar.ts,
    ):
        raise ValueError(f"event {event.event_id} does not belong to this bar")
    match event:
        case Trade():
            return bar if _counted(bar.trades_offset, offset) else _with_trade(bar, event, offset)
        case Ticker():
            return bar if _counted(bar.tickers_offset, offset) else _with_ticker(bar, event, offset)
        case Liquidation():
            if _counted(bar.liq_offset, offset):
                return bar
            return _with_liquidation(bar, event, offset)


def _counted(last: int | None, offset: int) -> bool:
    return last is not None and offset <= last


def _with_trade(bar: Bar, trade: Trade, offset: int) -> Bar:
    time, price = trade.event_time, trade.price
    # late trades arrive out of order, so open and close are decided by exchange time
    earliest = bar.first_trade_at is None or time < bar.first_trade_at
    latest = bar.last_trade_at is None or time >= bar.last_trade_at
    return replace(
        bar,
        open=price if earliest else bar.open,
        close=price if latest else bar.close,
        high=price if bar.high is None else max(bar.high, price),
        low=price if bar.low is None else min(bar.low, price),
        volume=bar.volume + trade.qty,
        buy_volume=bar.buy_volume + (trade.qty if trade.side == "buy" else _ZERO),
        sell_volume=bar.sell_volume + (trade.qty if trade.side == "sell" else _ZERO),
        trade_count=bar.trade_count + 1,
        first_trade_at=time if earliest else bar.first_trade_at,
        last_trade_at=time if latest else bar.last_trade_at,
        trades_offset=offset,
    )


def _with_ticker(bar: Bar, ticker: Ticker, offset: int) -> Bar:
    if bar.ticker_at is not None and ticker.event_time < bar.ticker_at:
        return replace(bar, tickers_offset=offset)
    return replace(
        bar,
        mark_close=ticker.mark_price,
        index_close=ticker.index_price,
        basis=basis_of(ticker.mark_price, ticker.index_price),
        funding_rate=ticker.funding_rate,
        open_interest=ticker.open_interest,
        ticker_at=ticker.event_time,
        tickers_offset=offset,
    )


def _with_liquidation(bar: Bar, liquidation: Liquidation, offset: int) -> Bar:
    usd = liquidation.price * liquidation.qty
    long = liquidation.side == "long"
    return replace(
        bar,
        liq_long_usd=bar.liq_long_usd + (usd if long else _ZERO),
        liq_short_usd=bar.liq_short_usd + (_ZERO if long else usd),
        liq_offset=offset,
    )
