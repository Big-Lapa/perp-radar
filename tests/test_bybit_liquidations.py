from collections.abc import Callable
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import pytest

from perp_radar.events import Liquidation
from tests.conftest import EVENT_MS, RECEIVED_AT, liquidation_entry, liquidation_message

Parse = Callable[[str], list[Any]]


def test_liquidation_is_normalized(parse: Parse) -> None:
    [liquidation] = parse(liquidation_message([liquidation_entry()]))

    assert liquidation == Liquidation(
        exchange="bybit",
        symbol="BTCUSDT",
        event_time=datetime(2026, 1, 15, 12, 0, tzinfo=UTC),
        received_at=RECEIVED_AT,
        event_id=f"bybit:BTCUSDT:liq:{EVENT_MS}:long:0.5:95000.00:0",
        side="long",
        price=Decimal("95000.00"),
        qty=Decimal("0.5"),
    )


# bybit reports the side of the position, so "Buy" means a long was closed
@pytest.mark.parametrize(("raw_side", "side"), [("Buy", "long"), ("Sell", "short")])
def test_side_is_the_liquidated_position(parse: Parse, raw_side: str, side: str) -> None:
    [liquidation] = parse(liquidation_message([liquidation_entry(S=raw_side)]))

    assert liquidation.side == side


def test_data_may_be_a_single_object(parse: Parse) -> None:
    [liquidation] = parse(liquidation_message(liquidation_entry()))

    assert isinstance(liquidation, Liquidation)


def test_identical_entries_in_one_message_get_different_ids(parse: Parse) -> None:
    first, second = parse(liquidation_message([liquidation_entry(), liquidation_entry()]))

    assert first.event_id.endswith(":0")
    assert second.event_id.endswith(":1")


def test_counter_is_per_identical_entry(parse: Parse) -> None:
    other = liquidation_entry(v="0.7")

    first, second = parse(liquidation_message([liquidation_entry(), other]))

    assert first.event_id.endswith(":0")
    assert second.event_id.endswith(":0")


def test_redelivered_message_gives_the_same_ids(parse: Parse) -> None:
    message = liquidation_message([liquidation_entry(), liquidation_entry()])

    assert [e.event_id for e in parse(message)] == [e.event_id for e in parse(message)]
