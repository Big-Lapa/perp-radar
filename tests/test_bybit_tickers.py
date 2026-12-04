from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import pytest

from perp_radar.events import DeadLetter, Ticker
from perp_radar.ingestor.bybit import BybitParser
from tests.conftest import (
    EVENT_MS,
    RECEIVED_AT,
    delta_message,
    ticker_fields,
    ticker_message,
)

Parse = Callable[[str], list[Any]]
EVENT_TIME = datetime(2026, 1, 15, 12, 0, tzinfo=UTC)


def test_snapshot_is_normalized(parse: Parse) -> None:
    [ticker] = parse(ticker_message(ticker_fields()))

    assert ticker == Ticker(
        exchange="bybit",
        symbol="BTCUSDT",
        event_time=EVENT_TIME,
        received_at=RECEIVED_AT,
        event_id=f"bybit:BTCUSDT:ticker:{EVENT_MS}:100",
        mark_price=Decimal("96501.00"),
        index_price=Decimal("96480.50"),
        last_price=Decimal("96500.10"),
        funding_rate=Decimal("0.0001"),
        next_funding_time=datetime(2026, 1, 15, 16, 0, tzinfo=UTC),
        open_interest=Decimal("52000.123"),
    )


def test_negative_funding_is_valid(parse: Parse) -> None:
    [ticker] = parse(ticker_message(ticker_fields(fundingRate="-0.0005")))

    assert ticker.funding_rate == Decimal("-0.0005")


@pytest.mark.parametrize(
    ("field", "value", "attribute", "expected"),
    [
        ("markPrice", "96600.00", "mark_price", Decimal("96600.00")),
        ("indexPrice", "96490.00", "index_price", Decimal("96490.00")),
        ("lastPrice", "96550.00", "last_price", Decimal("96550.00")),
        ("fundingRate", "0.0002", "funding_rate", Decimal("0.0002")),
        (
            "nextFundingTime",
            "1768521600000",
            "next_funding_time",
            datetime(2026, 1, 16, 0, 0, tzinfo=UTC),
        ),
        ("openInterest", "52100", "open_interest", Decimal("52100")),
    ],
)
def test_delta_is_merged_into_the_full_ticker(
    parse: Parse, field: str, value: str, attribute: str, expected: object
) -> None:
    [before] = parse(ticker_message(ticker_fields()))

    [after] = parse(delta_message(**{field: value}))

    assert getattr(after, attribute) == expected
    unchanged = {attribute, "event_time", "event_id"}
    assert after.model_dump(exclude=unchanged) == before.model_dump(exclude=unchanged)
    assert after.event_time == EVENT_TIME + timedelta(milliseconds=100)
    assert after.event_id == f"bybit:BTCUSDT:ticker:{EVENT_MS + 100}:101"


def test_delta_with_only_order_book_changes_emits_nothing(parse: Parse) -> None:
    parse(ticker_message(ticker_fields()))

    assert parse(delta_message(bid1Price="96499.00", ask1Price="96500.50")) == []


def test_same_value_written_differently_is_not_a_change(parse: Parse) -> None:
    parse(ticker_message(ticker_fields()))

    assert parse(delta_message(markPrice="96501")) == []


def test_nothing_is_emitted_until_all_fields_are_known(parse: Parse) -> None:
    partial = ticker_fields()
    del partial["indexPrice"]

    assert parse(ticker_message(partial)) == []
    [ticker] = parse(delta_message(indexPrice="96480.50"))
    assert ticker.index_price == Decimal("96480.50")


def test_delta_before_any_snapshot_emits_nothing(parse: Parse) -> None:
    assert parse(delta_message(markPrice="96600.00")) == []


def test_new_snapshot_replaces_the_state(parse: Parse) -> None:
    parse(ticker_message(ticker_fields()))
    partial = ticker_fields()
    del partial["openInterest"]

    assert parse(ticker_message(partial, cs=200)) == []


def test_reset_forgets_the_state() -> None:
    parser = BybitParser()
    parser.parse(ticker_message(ticker_fields()), RECEIVED_AT)

    parser.reset()

    assert parser.parse(delta_message(markPrice="96600.00"), RECEIVED_AT) == []
    assert len(parser.parse(ticker_message(ticker_fields()), RECEIVED_AT)) == 1


def test_symbols_keep_separate_state(parse: Parse) -> None:
    parse(ticker_message(ticker_fields()))
    eth = ticker_message(ticker_fields(symbol="ETHUSDT", markPrice="3300.00")).replace(
        "tickers.BTCUSDT", "tickers.ETHUSDT"
    )
    parse(eth)

    [btc] = parse(delta_message(openInterest="52100"))

    assert btc.symbol == "BTCUSDT"
    assert btc.mark_price == Decimal("96501.00")


@pytest.mark.parametrize("bad_value", ["", "abc", "-1"])
def test_bad_delta_goes_to_dead_letters_and_keeps_the_state(parse: Parse, bad_value: str) -> None:
    parse(ticker_message(ticker_fields()))
    bad = delta_message(markPrice=bad_value)

    [dead] = parse(bad)
    [ticker] = parse(delta_message(ts=EVENT_MS + 200, cs=102, openInterest="52100"))

    assert isinstance(dead, DeadLetter)
    assert dead.payload == bad
    assert ticker.mark_price == Decimal("96501.00")
