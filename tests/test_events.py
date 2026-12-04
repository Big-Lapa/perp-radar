from datetime import datetime
from decimal import Decimal
from typing import Any

import pytest
from pydantic import ValidationError

from perp_radar.events import Liquidation, Trade
from tests.conftest import RECEIVED_AT


def trade_data(**overrides: Any) -> dict[str, Any]:
    data = {
        "exchange": "bybit",
        "symbol": "BTCUSDT",
        "event_time": RECEIVED_AT,
        "received_at": RECEIVED_AT,
        "event_id": "bybit:BTCUSDT:trade:1",
        "price": Decimal("96500.10"),
        "qty": Decimal("0.001"),
        "side": "buy",
        "trade_id": "1",
    }
    return data | overrides


def test_decimals_survive_a_json_round_trip_exactly() -> None:
    trade = Trade(**trade_data(price=Decimal("0.100000000000000000001")))

    restored = Trade.model_validate_json(trade.model_dump_json())

    assert restored == trade
    assert restored.price == Decimal("0.100000000000000000001")


def test_decimals_are_written_to_json_as_strings() -> None:
    payload = Trade(**trade_data()).model_dump_json()

    assert '"price":"96500.10"' in payload
    assert '"qty":"0.001"' in payload


def test_key_groups_events_of_one_symbol() -> None:
    assert Trade(**trade_data()).key == "bybit:BTCUSDT"


@pytest.mark.parametrize(
    "overrides",
    [
        {"price": Decimal("0")},
        {"price": Decimal("-1")},
        {"price": Decimal("NaN")},
        {"qty": Decimal("0")},
        {"side": "Buy"},
        {"exchange": "okx"},
        {"symbol": ""},
        {"event_time": datetime(2026, 1, 15, 12, 0)},
    ],
)
def test_invalid_trade_is_rejected(overrides: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        Trade(**trade_data(**overrides))


def test_events_are_immutable() -> None:
    trade = Trade(**trade_data())

    with pytest.raises(ValidationError):
        trade.price = Decimal("1")


def test_liquidation_side_is_the_position_that_was_closed() -> None:
    data = trade_data(side="buy")
    del data["trade_id"]

    with pytest.raises(ValidationError):
        Liquidation(**data)
    assert Liquidation(**data | {"side": "long"}).side == "long"
