"""Parsing of Binance USDS-M futures market streams. No I/O here."""

import json
from collections.abc import Sequence
from datetime import datetime
from decimal import Decimal
from typing import Any, Literal

import structlog

from perp_radar.events import DeadLetter, Liquidation, Ticker, Trade
from perp_radar.ingestor.parsing import (
    BAD_DATA,
    Parsed,
    from_ms,
    to_decimal,
    to_non_negative,
    to_positive,
)

log = structlog.get_logger()

STREAMS = ("aggTrade", "markPrice@1s", "forceOrder")

# m tells whether the buyer was the maker, which makes the taker the seller
_TAKER_SIDES: dict[bool, Literal["buy", "sell"]] = {True: "sell", False: "buy"}
# binance reports the side of the closing order: selling closes a long
_POSITION_SIDES: dict[str, Literal["long", "short"]] = {"SELL": "long", "BUY": "short"}


def subscribe_message(symbols: Sequence[str]) -> str:
    params = [f"{symbol.lower()}@{stream}" for symbol in symbols for stream in STREAMS]
    return json.dumps({"method": "SUBSCRIBE", "params": params, "id": 1})


class BinanceParser:
    """Turns raw messages into events.

    No single stream carries a whole ticker: mark, index and funding come from
    markPrice, the last price from trades and open interest from REST, which is
    fed in through set_open_interest().
    """

    def __init__(self) -> None:
        self._open_interest: dict[str, Decimal] = {}
        self.reset()

    def reset(self) -> None:
        """Forgets what came from the stream. Polled values stay valid."""
        self._last_trade: dict[str, tuple[datetime, Decimal]] = {}
        self._published: dict[str, dict[str, object]] = {}

    def set_open_interest(self, symbol: str, value: Decimal) -> None:
        self._open_interest[symbol] = value

    def parse(self, raw: str, received_at: datetime) -> list[Parsed]:
        def dead(stream: str, error: str) -> DeadLetter:
            return DeadLetter(
                exchange="binance",
                stream=stream,
                payload=raw,
                error=error,
                received_at=received_at,
            )

        try:
            message = json.loads(raw)
        except ValueError as error:
            return [dead("unknown", f"invalid json: {error}")]
        if not isinstance(message, dict):
            return [dead("unknown", "message is not an object")]

        kind = message.get("e")
        if not isinstance(kind, str):
            if "error" in message:
                log.error("binance rejected a request", reply=message)
                return []
            return [] if "result" in message else [dead("unknown", "message has no event type")]

        build = {
            "aggTrade": self._trade,
            "markPriceUpdate": self._ticker,
            "forceOrder": self._liquidation,
        }.get(kind)
        if build is None:
            return [dead(kind, "unknown event type")]
        try:
            event = build(message, received_at)
        except BAD_DATA as error:
            return [dead(kind, repr(error))]
        return [] if event is None else [event]

    def _trade(self, message: Any, received_at: datetime) -> Parsed:
        symbol, trade_id = message["s"], int(message["a"])
        trade = Trade(
            exchange="binance",
            symbol=symbol,
            event_time=from_ms(message["T"]),
            received_at=received_at,
            event_id=f"binance:{symbol}:trade:{trade_id}",
            price=message["p"],
            # q covers all market trades, nq would leave out those with RPI orders
            qty=message["q"],
            side=_TAKER_SIDES[message["m"]],
            trade_id=str(trade_id),
        )
        last = self._last_trade.get(symbol)
        if last is None or trade.event_time >= last[0]:
            self._last_trade[symbol] = (trade.event_time, trade.price)
        return trade

    def _ticker(self, message: Any, received_at: datetime) -> Ticker | None:
        symbol, event_ms = message["s"], message["E"]
        values: dict[str, object] = {
            "mark_price": to_positive(message["p"]),
            "index_price": to_positive(message["i"]),
            "funding_rate": to_decimal(message["r"]),
            "next_funding_time": from_ms(message["T"]),
        }
        last, open_interest = self._last_trade.get(symbol), self._open_interest.get(symbol)
        if last is None or open_interest is None:
            return None
        values |= {"last_price": last[1], "open_interest": open_interest}
        if values == self._published.get(symbol):
            return None
        ticker = Ticker.model_validate(
            {
                "exchange": "binance",
                "symbol": symbol,
                "event_time": from_ms(event_ms),
                "received_at": received_at,
                "event_id": f"binance:{symbol}:ticker:{event_ms}",
                **values,
            }
        )
        self._published[symbol] = values
        return ticker

    def _liquidation(self, message: Any, received_at: datetime) -> Liquidation | None:
        order = message["o"]
        symbol = order["s"]
        side = _POSITION_SIDES[order["S"]]
        # z and ap describe what was filled; an order may expire without filling
        if to_non_negative(order["z"]) == 0:
            return None
        return Liquidation(
            exchange="binance",
            symbol=symbol,
            event_time=from_ms(order["T"]),
            received_at=received_at,
            # at most one liquidation per symbol is pushed each second
            event_id=f"binance:{symbol}:liq:{order['T']}:{side}:{order['z']}:{order['ap']}",
            side=side,
            price=to_positive(order["ap"]),
            qty=to_positive(order["z"]),
        )
