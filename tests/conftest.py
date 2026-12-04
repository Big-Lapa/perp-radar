import json
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

import pytest

RECEIVED_AT = datetime(2026, 1, 15, 12, 0, 1, tzinfo=UTC)
EVENT_MS = 1768478400000  # 2026-01-15 12:00:00 UTC


def trade_entry(**overrides: Any) -> dict[str, Any]:
    entry = {
        "T": EVENT_MS,
        "s": "BTCUSDT",
        "S": "Buy",
        "v": "0.001",
        "p": "96500.10",
        "L": "PlusTick",
        "i": "20f43950-d8dd-5b31-9112-a178eb6023af",
        "BT": False,
    }
    return entry | overrides


def trade_message(*entries: dict[str, Any]) -> str:
    return json.dumps(
        {
            "topic": "publicTrade.BTCUSDT",
            "type": "snapshot",
            "ts": EVENT_MS,
            "data": list(entries) or [trade_entry()],
        }
    )


def ticker_fields(**overrides: Any) -> dict[str, Any]:
    fields = {
        "symbol": "BTCUSDT",
        "lastPrice": "96500.10",
        "markPrice": "96501.00",
        "indexPrice": "96480.50",
        "fundingRate": "0.0001",
        "nextFundingTime": "1768492800000",
        "openInterest": "52000.123",
        "bid1Price": "96500.00",
        "ask1Price": "96500.10",
    }
    return fields | overrides


def ticker_message(
    data: dict[str, Any], *, kind: str = "snapshot", ts: int = EVENT_MS, cs: int = 100
) -> str:
    return json.dumps({"topic": "tickers.BTCUSDT", "type": kind, "ts": ts, "cs": cs, "data": data})


def delta_message(ts: int = EVENT_MS + 100, cs: int = 101, **fields: Any) -> str:
    return ticker_message({"symbol": "BTCUSDT"} | fields, kind="delta", ts=ts, cs=cs)


def liquidation_entry(**overrides: Any) -> dict[str, Any]:
    entry = {"T": EVENT_MS, "s": "BTCUSDT", "S": "Buy", "v": "0.5", "p": "95000.00"}
    return entry | overrides


def liquidation_message(data: Any) -> str:
    return json.dumps(
        {"topic": "allLiquidation.BTCUSDT", "type": "snapshot", "ts": EVENT_MS, "data": data}
    )


@pytest.fixture
def parse() -> Callable[[str], list[Any]]:
    """Parse messages with one parser, so ticker state carries over between calls."""
    from perp_radar.ingestor.bybit import BybitParser

    parser = BybitParser()
    return lambda raw: parser.parse(raw, RECEIVED_AT)
