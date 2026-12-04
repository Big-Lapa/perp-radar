from collections.abc import Callable
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import pytest

from perp_radar.events import Trade
from tests.conftest import RECEIVED_AT, trade_entry, trade_message

Parse = Callable[[str], list[Any]]


def test_trade_is_normalized(parse: Parse) -> None:
    [trade] = parse(trade_message())

    assert trade == Trade(
        exchange="bybit",
        symbol="BTCUSDT",
        event_time=datetime(2026, 1, 15, 12, 0, tzinfo=UTC),
        received_at=RECEIVED_AT,
        event_id="bybit:BTCUSDT:trade:20f43950-d8dd-5b31-9112-a178eb6023af",
        price=Decimal("96500.10"),
        qty=Decimal("0.001"),
        side="buy",
        trade_id="20f43950-d8dd-5b31-9112-a178eb6023af",
    )


@pytest.mark.parametrize(("raw_side", "side"), [("Buy", "buy"), ("Sell", "sell")])
def test_side_is_the_taker_side(parse: Parse, raw_side: str, side: str) -> None:
    [trade] = parse(trade_message(trade_entry(S=raw_side)))

    assert trade.side == side


def test_every_trade_in_a_message_is_emitted_in_order(parse: Parse) -> None:
    trades = parse(trade_message(trade_entry(i="a"), trade_entry(i="b")))

    assert [t.trade_id for t in trades] == ["a", "b"]


def test_block_trades_are_kept(parse: Parse) -> None:
    [trade] = parse(trade_message(trade_entry(BT=True)))

    assert isinstance(trade, Trade)


def test_same_message_always_gives_the_same_id(parse: Parse) -> None:
    [first] = parse(trade_message())
    [second] = parse(trade_message())

    assert first.event_id == second.event_id
