"""Parsing of Bybit V5 public linear streams. No I/O here."""

import json
from collections import Counter
from collections.abc import Callable, Sequence
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, Literal

import structlog
from pydantic import TypeAdapter

from perp_radar.events import (
    DeadLetter,
    Liquidation,
    NonNegativeDecimal,
    PositiveDecimal,
    Ticker,
    Trade,
)

log = structlog.get_logger()

Parsed = Trade | Ticker | Liquidation | DeadLetter

STREAMS = ("publicTrade", "tickers", "allLiquidation")

_TAKER_SIDES: dict[str, Literal["buy", "sell"]] = {"Buy": "buy", "Sell": "sell"}
# bybit reports the side of the position, not of the closing order
_POSITION_SIDES: dict[str, Literal["long", "short"]] = {"Buy": "long", "Sell": "short"}

# anything a malformed payload can raise; pydantic errors are ValueErrors
_BAD_DATA = (KeyError, TypeError, ValueError, OverflowError)

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def _from_ms(value: Any) -> datetime:
    return _EPOCH + timedelta(milliseconds=int(value))


_positive = TypeAdapter(PositiveDecimal).validate_python
_non_negative = TypeAdapter(NonNegativeDecimal).validate_python
_decimal = TypeAdapter(Decimal).validate_python

_TICKER_FIELDS: dict[str, tuple[str, Callable[[Any], object]]] = {
    "markPrice": ("mark_price", _positive),
    "indexPrice": ("index_price", _positive),
    "lastPrice": ("last_price", _positive),
    "fundingRate": ("funding_rate", _decimal),
    "nextFundingTime": ("next_funding_time", _from_ms),
    "openInterest": ("open_interest", _non_negative),
}


def subscribe_message(symbols: Sequence[str]) -> str:
    args = [f"{stream}.{symbol}" for symbol in symbols for stream in STREAMS]
    return json.dumps({"op": "subscribe", "args": args})


class BybitParser:
    """Turns raw messages into events.

    Tickers arrive as a snapshot followed by deltas, so the parser keeps the last
    known fields of every symbol. Call reset() when the connection is replaced.
    """

    def __init__(self) -> None:
        self._tickers: dict[str, dict[str, object]] = {}

    def reset(self) -> None:
        self._tickers.clear()

    def parse(self, raw: str, received_at: datetime) -> list[Parsed]:
        def dead(stream: str, error: str) -> DeadLetter:
            return DeadLetter(
                exchange="bybit", stream=stream, payload=raw, error=error, received_at=received_at
            )

        try:
            message = json.loads(raw)
        except ValueError as error:
            return [dead("unknown", f"invalid json: {error}")]
        if not isinstance(message, dict):
            return [dead("unknown", "message is not an object")]

        topic = message.get("topic")
        if not isinstance(topic, str):
            if "op" not in message:
                return [dead("unknown", "message has no topic")]
            if message.get("success") is False:
                log.error("bybit rejected a request", reply=message)
            return []

        stream = topic.partition(".")[0]
        build: Callable[[Any, datetime], Parsed | None]
        try:
            if stream == "publicTrade":
                entries = _as_list(message["data"])
                build = self._trade
            elif stream == "allLiquidation":
                data = message["data"]
                entries = [data] if isinstance(data, dict) else _as_list(data)
                build = self._liquidation_builder()
            elif stream == "tickers":
                entries = [message]
                build = self._ticker
            else:
                return [dead(topic, "unknown topic")]
        except _BAD_DATA as error:
            return [dead(topic, repr(error))]

        parsed: list[Parsed] = []
        for entry in entries:
            try:
                event = build(entry, received_at)
            except _BAD_DATA as error:
                parsed.append(dead(topic, repr(error)))
            else:
                if event is not None:
                    parsed.append(event)
        return parsed

    def _trade(self, entry: Any, received_at: datetime) -> Trade:
        return Trade(
            exchange="bybit",
            symbol=entry["s"],
            event_time=_from_ms(entry["T"]),
            received_at=received_at,
            event_id=f"bybit:{entry['s']}:trade:{entry['i']}",
            price=entry["p"],
            qty=entry["v"],
            side=_TAKER_SIDES[entry["S"]],
            trade_id=entry["i"],
        )

    def _liquidation_builder(self) -> Callable[[Any, datetime], Liquidation]:
        # liquidations carry no id, so identical entries of one message are numbered
        seen: Counter[str] = Counter()

        def build(entry: Any, received_at: datetime) -> Liquidation:
            side = _POSITION_SIDES[entry["S"]]
            base = f"bybit:{entry['s']}:liq:{entry['T']}:{side}:{entry['v']}:{entry['p']}"
            liquidation = Liquidation(
                exchange="bybit",
                symbol=entry["s"],
                event_time=_from_ms(entry["T"]),
                received_at=received_at,
                event_id=f"{base}:{seen[base]}",
                side=side,
                price=entry["p"],
                qty=entry["v"],
            )
            seen[base] += 1
            return liquidation

        return build

    def _ticker(self, message: Any, received_at: datetime) -> Ticker | None:
        data = message["data"]
        symbol = data["symbol"]
        timestamp, sequence = message["ts"], message["cs"]
        kind = message["type"]
        if kind not in ("snapshot", "delta"):
            raise ValueError(f"unknown ticker type {kind!r}")
        patch = {
            name: convert(data[field])
            for field, (name, convert) in _TICKER_FIELDS.items()
            if field in data
        }

        previous = self._tickers.get(symbol)
        if kind == "delta" and previous is None:
            return None
        state = patch if kind == "snapshot" or previous is None else previous | patch

        ticker = None
        if state != previous and len(state) == len(_TICKER_FIELDS):
            ticker = Ticker.model_validate(
                {
                    "exchange": "bybit",
                    "symbol": symbol,
                    "event_time": _from_ms(timestamp),
                    "received_at": received_at,
                    "event_id": f"bybit:{symbol}:ticker:{timestamp}:{sequence}",
                    **state,
                }
            )
        # stored only after everything above succeeded, so a bad delta leaves no trace
        self._tickers[symbol] = state
        return ticker


def _as_list(data: Any) -> list[Any]:
    if not isinstance(data, list):
        raise TypeError("data is not a list")
    return data
