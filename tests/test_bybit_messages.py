import json
from collections.abc import Callable
from typing import Any

import pytest
from structlog.testing import capture_logs

from perp_radar.events import DeadLetter, Trade
from perp_radar.ingestor.bybit import subscribe_message
from tests.conftest import RECEIVED_AT, trade_entry, trade_message

Parse = Callable[[str], list[Any]]


def test_subscribes_to_all_three_streams_of_every_symbol() -> None:
    message = json.loads(subscribe_message(["BTCUSDT", "ETHUSDT"]))

    assert message["op"] == "subscribe"
    assert sorted(message["args"]) == [
        "allLiquidation.BTCUSDT",
        "allLiquidation.ETHUSDT",
        "publicTrade.BTCUSDT",
        "publicTrade.ETHUSDT",
        "tickers.BTCUSDT",
        "tickers.ETHUSDT",
    ]


@pytest.mark.parametrize(
    "reply",
    [
        {"success": True, "ret_msg": "pong", "conn_id": "x", "req_id": "", "op": "ping"},
        {"success": True, "ret_msg": "subscribe", "conn_id": "x", "op": "subscribe"},
    ],
)
def test_service_replies_are_ignored(parse: Parse, reply: dict[str, Any]) -> None:
    assert parse(json.dumps(reply)) == []


def test_rejected_subscription_is_logged_as_error(parse: Parse) -> None:
    reply = {"success": False, "ret_msg": "error:handler not found", "op": "subscribe"}

    with capture_logs() as logs:
        assert parse(json.dumps(reply)) == []

    [entry] = [e for e in logs if e["log_level"] == "error"]
    assert "handler not found" in str(entry)


@pytest.mark.parametrize(
    ("raw", "stream"),
    [
        ("not json", "unknown"),
        ("[1, 2]", "unknown"),
        ('{"foo": 1}', "unknown"),
        ('{"topic": "kline.1.BTCUSDT", "data": []}', "kline.1.BTCUSDT"),
        ('{"topic": "publicTrade.BTCUSDT", "ts": 1}', "publicTrade.BTCUSDT"),
        ('{"topic": "publicTrade.BTCUSDT", "ts": 1, "data": "x"}', "publicTrade.BTCUSDT"),
        ('{"topic": "tickers.BTCUSDT", "type": "snapshot", "data": {}}', "tickers.BTCUSDT"),
        ('{"topic": "allLiquidation.BTCUSDT", "data": [null]}', "allLiquidation.BTCUSDT"),
    ],
)
def test_unreadable_message_becomes_a_dead_letter(parse: Parse, raw: str, stream: str) -> None:
    [dead] = parse(raw)

    assert isinstance(dead, DeadLetter)
    assert dead.exchange == "bybit"
    assert dead.stream == stream
    assert dead.payload == raw
    assert dead.error
    assert dead.received_at == RECEIVED_AT


@pytest.mark.parametrize(
    "broken",
    [{"p": "abc"}, {"p": "0"}, {"S": "Hold"}, {"T": "yesterday"}, {"i": None}],
)
def test_one_bad_trade_does_not_drop_the_rest(parse: Parse, broken: dict[str, Any]) -> None:
    raw = trade_message(trade_entry(i="good"), trade_entry(**{"i": "bad"} | broken))

    good, dead = parse(raw)

    assert isinstance(good, Trade)
    assert good.trade_id == "good"
    assert isinstance(dead, DeadLetter)
    assert dead.payload == raw
