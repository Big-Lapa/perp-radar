from decimal import Decimal

import pytest

from perp_radar.aggregator.bars import Bar, apply, minute_of, new_bar
from tests.market import MINUTE, at, liquidation, ticker, trade


def build(*events: object) -> Bar:
    """Applies events as if they were consumed in this order."""
    bar = new_bar("bybit", "BTCUSDT", MINUTE)
    for offset, event in enumerate(events):
        bar = apply(bar, event, offset)
    return bar


@pytest.mark.parametrize(
    ("seconds", "minute"), [(0, 0), (0.001, 0), (59.999, 0), (60, 60), (119, 60), (-0.001, -60)]
)
def test_events_belong_to_the_minute_they_happened_in(seconds: float, minute: float) -> None:
    assert minute_of(at(seconds)) == at(minute)


def test_empty_bar_has_no_prices_and_zero_volumes() -> None:
    bar = build()

    assert (bar.open, bar.high, bar.low, bar.close) == (None, None, None, None)
    assert bar.volume == bar.buy_volume == bar.sell_volume == 0
    assert bar.liq_long_usd == bar.liq_short_usd == 0
    assert bar.trade_count == 0
    assert bar.basis is None


def test_trades_build_ohlc_and_volumes() -> None:
    bar = build(
        trade(1, "100", "1", "buy"),
        trade(2, "110", "2", "sell"),
        trade(3, "90", "0.5", "buy"),
        trade(4, "105", "1", "sell"),
    )

    assert (bar.open, bar.high, bar.low, bar.close) == (100, 110, 90, 105)
    assert bar.volume == Decimal("4.5")
    assert bar.buy_volume == Decimal("1.5")
    assert bar.sell_volume == 3
    assert bar.trade_count == 4


def test_volumes_add_up_without_rounding_errors() -> None:
    bar = build(*[trade(i, qty="0.1") for i in range(3)])

    assert bar.volume == Decimal("0.3")


# a late trade may arrive after newer ones, open and close follow exchange time
def test_open_and_close_follow_event_time_not_arrival_order() -> None:
    bar = build(trade(20, "100"), trade(40, "110"), trade(5, "95"), trade(30, "120"))

    assert bar.open == 95
    assert bar.close == 110
    assert bar.high == 120


def test_trades_with_the_same_time_keep_arrival_order() -> None:
    bar = build(trade(1, "100"), trade(1, "101"))

    assert (bar.open, bar.close) == (100, 101)


def test_ticker_sets_the_closing_market_state() -> None:
    bar = build(ticker(1), ticker(30, mark="102", funding="-0.0002", open_interest="6000"))

    assert bar.mark_close == 102
    assert bar.index_close == 100
    assert bar.basis == Decimal("0.02")
    assert bar.funding_rate == Decimal("-0.0002")
    assert bar.open_interest == 6000
    assert bar.trade_count == 0


def test_older_ticker_does_not_replace_a_newer_one() -> None:
    bar = build(ticker(30, mark="102"), ticker(10, mark="105"))

    assert bar.mark_close == 102


def test_liquidations_are_summed_in_usd_per_position_side() -> None:
    bar = build(
        liquidation(1, "long", price="100", qty="2"),
        liquidation(2, "long", price="50", qty="1"),
        liquidation(3, "short", price="200", qty="0.5"),
    )

    assert bar.liq_long_usd == 250
    assert bar.liq_short_usd == 100
    assert bar.open is None
    assert bar.volume == 0


def test_bar_remembers_the_last_offset_of_every_stream() -> None:
    bar = new_bar("bybit", "BTCUSDT", MINUTE)
    bar = apply(bar, trade(1), 7)
    bar = apply(bar, ticker(2), 3)
    bar = apply(bar, liquidation(3), 11)

    assert (bar.trades_offset, bar.tickers_offset, bar.liq_offset) == (7, 3, 11)


@pytest.mark.parametrize("event", [trade(1), ticker(1), liquidation(1)])
@pytest.mark.parametrize("offset", [4, 5])
def test_already_counted_offset_changes_nothing(event: object, offset: int) -> None:
    bar = apply(new_bar("bybit", "BTCUSDT", MINUTE), event, 5)

    assert apply(bar, event, offset) == bar


def test_offsets_of_different_streams_are_independent() -> None:
    bar = apply(new_bar("bybit", "BTCUSDT", MINUTE), trade(1), 100)

    bar = apply(bar, liquidation(2), 0)

    assert bar.liq_long_usd == 200


def test_older_ticker_still_advances_the_offset() -> None:
    bar = apply(new_bar("bybit", "BTCUSDT", MINUTE), ticker(30), 1)

    assert apply(bar, ticker(10), 2).tickers_offset == 2


def test_applying_returns_a_new_bar() -> None:
    empty = new_bar("bybit", "BTCUSDT", MINUTE)

    apply(empty, trade(1), 0)

    assert empty.trade_count == 0


@pytest.mark.parametrize("event", [trade(60), trade(-1), trade(1, symbol="ETHUSDT")])
def test_event_of_another_bar_is_refused(event: object) -> None:
    with pytest.raises(ValueError):
        apply(new_bar("bybit", "BTCUSDT", MINUTE), event, 0)
