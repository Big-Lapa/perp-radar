"""Builders of binance stream messages."""

import json
from typing import Any

EVENT_MS = 1768478400000  # 2026-01-15 12:00:00 UTC


def agg_trade(**overrides: Any) -> str:
    message = {
        "e": "aggTrade",
        "E": EVENT_MS + 20,
        "s": "BTCUSDT",
        "a": 3574769497,
        "p": "96500.10",
        "q": "0.004",
        "nq": "0.003",
        "f": 1,
        "l": 2,
        "T": EVENT_MS,
        "m": False,
        "st": 1,
    }
    return json.dumps(message | overrides)


def mark_price(**overrides: Any) -> str:
    message = {
        "e": "markPriceUpdate",
        "E": EVENT_MS,
        "s": "BTCUSDT",
        "p": "96501.00000000",
        "ap": "96501.00000000",
        "P": "96600.00000000",
        "i": "96480.50000000",
        "r": "0.00009249",
        "T": 1768492800000,
        "st": 1,
    }
    return json.dumps(message | overrides)


def force_order(**overrides: Any) -> str:
    order = {
        "s": "BTCUSDT",
        "S": "SELL",
        "o": "LIMIT",
        "f": "IOC",
        "q": "0.9",
        "p": "95000.00",
        "ap": "95100.50",
        "X": "FILLED",
        "l": "0.1",
        "z": "0.5",
        "T": EVENT_MS,
    }
    return json.dumps({"e": "forceOrder", "E": EVENT_MS + 5, "o": order | overrides})
