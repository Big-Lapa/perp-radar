import json
from collections.abc import Callable
from typing import Any

import pytest

from perp_radar.kafka import to_record
from tests.conftest import (
    liquidation_entry,
    liquidation_message,
    ticker_fields,
    ticker_message,
    trade_message,
)

Parse = Callable[[str], list[Any]]


@pytest.mark.parametrize(
    ("raw", "topic"),
    [
        (trade_message(), "md.trades"),
        (ticker_message(ticker_fields()), "md.tickers"),
        (liquidation_message([liquidation_entry()]), "md.liquidations"),
        ("not json", "md.dlq"),
    ],
)
def test_every_item_has_its_topic(parse: Parse, raw: str, topic: str) -> None:
    [item] = parse(raw)

    assert to_record(item).topic == topic


def test_event_is_keyed_by_exchange_and_symbol(parse: Parse) -> None:
    [trade] = parse(trade_message())

    record = to_record(trade)

    assert record.key == b"bybit:BTCUSDT"
    assert json.loads(record.value) == json.loads(trade.model_dump_json())


def test_dead_letter_is_keyed_by_exchange(parse: Parse) -> None:
    [dead] = parse("not json")

    record = to_record(dead)

    assert record.key == b"bybit"
    assert json.loads(record.value)["payload"] == "not json"
