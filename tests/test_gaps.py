from datetime import timedelta

import pytest

from perp_radar.ingestor.gaps import OutageTracker, TradeGap, TradeGaps
from tests.market import at, trade


def binance_trade(trade_id: int, symbol: str = "BTCUSDT"):  # type: ignore[no-untyped-def]
    return trade(1, symbol=symbol).model_copy(
        update={"exchange": "binance", "trade_id": str(trade_id)}
    )


def test_consecutive_ids_are_not_a_gap() -> None:
    gaps = TradeGaps()

    assert [gaps.observe(binance_trade(n)) for n in (10, 11, 12)] == [None, None, None]


def test_jump_in_ids_reports_the_missing_range() -> None:
    gaps = TradeGaps()
    gaps.observe(binance_trade(10))

    gap = gaps.observe(binance_trade(14))

    assert gap == TradeGap(symbol="BTCUSDT", first_missing=11, last_missing=13)
    assert gap.count == 3


@pytest.mark.parametrize("repeated", [12, 7])
def test_repeated_or_older_id_neither_reports_nor_rewinds(repeated: int) -> None:
    gaps = TradeGaps()
    gaps.observe(binance_trade(12))

    assert gaps.observe(binance_trade(repeated)) is None
    assert gaps.observe(binance_trade(13)) is None


def test_symbols_are_followed_separately() -> None:
    gaps = TradeGaps()
    gaps.observe(binance_trade(10))

    assert gaps.observe(binance_trade(500, "ETHUSDT")) is None


def test_bybit_ids_carry_no_order() -> None:
    gaps = TradeGaps()
    gaps.observe(trade(1))

    assert gaps.observe(trade(2)) is None


def test_data_without_a_drop_is_no_outage() -> None:
    outages = OutageTracker()

    assert outages.data(at(0)) is None
    assert outages.data(at(100)) is None


def test_outage_lasts_from_the_last_data_to_the_first_after_reconnect() -> None:
    outages = OutageTracker()
    outages.data(at(0))
    outages.lost()
    outages.lost()

    assert outages.data(at(34)) == timedelta(seconds=34)
    assert outages.data(at(35)) is None


def test_failing_before_any_data_is_no_outage() -> None:
    outages = OutageTracker()
    outages.lost()

    assert outages.data(at(5)) is None
