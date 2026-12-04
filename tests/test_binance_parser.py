import json
from collections.abc import Callable
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import pytest
from structlog.testing import capture_logs

from perp_radar.events import DeadLetter, Liquidation, Ticker, Trade
from perp_radar.ingestor.binance import BinanceParser, subscribe_message
from tests.binance import EVENT_MS, agg_trade, force_order, mark_price
from tests.conftest import RECEIVED_AT

EVENT_TIME = datetime(2026, 1, 15, 12, 0, tzinfo=UTC)


@pytest.fixture
def parser() -> BinanceParser:
    return BinanceParser()


Parse = Callable[[str], list[Any]]


@pytest.fixture
def feed(parser: BinanceParser) -> Parse:
    return lambda raw: parser.parse(raw, RECEIVED_AT)


@pytest.fixture
def ready(parser: BinanceParser, feed: Parse) -> BinanceParser:
    """A parser that already knows everything a ticker needs except the mark price."""
    parser.set_open_interest("BTCUSDT", Decimal("120146.196"))
    feed(agg_trade())
    return parser


def test_subscribes_to_all_three_streams_of_every_symbol() -> None:
    message = json.loads(subscribe_message(["BTCUSDT", "ETHUSDT"]))

    assert message["method"] == "SUBSCRIBE"
    assert "id" in message
    assert sorted(message["params"]) == [
        "btcusdt@aggTrade",
        "btcusdt@forceOrder",
        "btcusdt@markPrice@1s",
        "ethusdt@aggTrade",
        "ethusdt@forceOrder",
        "ethusdt@markPrice@1s",
    ]


def test_trade_is_normalized(feed: Parse) -> None:
    [trade] = feed(agg_trade())

    assert trade == Trade(
        exchange="binance",
        symbol="BTCUSDT",
        event_time=EVENT_TIME,
        received_at=RECEIVED_AT,
        event_id="binance:BTCUSDT:trade:3574769497",
        price=Decimal("96500.10"),
        # all market trades, including the ones nq leaves out
        qty=Decimal("0.004"),
        side="buy",
        trade_id="3574769497",
    )


# m says the buyer was the maker, so the taker was the seller
@pytest.mark.parametrize(("buyer_is_maker", "side"), [(True, "sell"), (False, "buy")])
def test_side_is_the_taker_side(feed: Parse, buyer_is_maker: bool, side: str) -> None:
    [trade] = feed(agg_trade(m=buyer_is_maker))

    assert trade.side == side


def test_liquidation_is_normalized(feed: Parse) -> None:
    [liquidation] = feed(force_order())

    assert liquidation == Liquidation(
        exchange="binance",
        symbol="BTCUSDT",
        event_time=EVENT_TIME,
        received_at=RECEIVED_AT,
        event_id=f"binance:BTCUSDT:liq:{EVENT_MS}:long:0.5:95100.50",
        side="long",
        # what was actually filled, not what the order asked for
        price=Decimal("95100.50"),
        qty=Decimal("0.5"),
    )


# binance reports the side of the closing order, the opposite of bybit
@pytest.mark.parametrize(("order_side", "side"), [("SELL", "long"), ("BUY", "short")])
def test_liquidation_side_is_the_closed_position(feed: Parse, order_side: str, side: str) -> None:
    [liquidation] = feed(force_order(S=order_side))

    assert liquidation.side == side


def test_liquidation_with_nothing_filled_is_skipped(feed: Parse) -> None:
    assert feed(force_order(z="0", ap="0", X="EXPIRED")) == []


def test_ticker_combines_mark_price_last_trade_and_open_interest(
    ready: BinanceParser, feed: Parse
) -> None:
    [ticker] = feed(mark_price())

    assert ticker == Ticker(
        exchange="binance",
        symbol="BTCUSDT",
        event_time=EVENT_TIME,
        received_at=RECEIVED_AT,
        event_id=f"binance:BTCUSDT:ticker:{EVENT_MS}",
        mark_price=Decimal("96501"),
        index_price=Decimal("96480.5"),
        last_price=Decimal("96500.10"),
        funding_rate=Decimal("0.00009249"),
        next_funding_time=datetime(2026, 1, 15, 16, 0, tzinfo=UTC),
        open_interest=Decimal("120146.196"),
    )


@pytest.mark.parametrize("missing", ["open interest", "trade"])
def test_no_ticker_until_every_source_has_spoken(
    parser: BinanceParser, feed: Parse, missing: str
) -> None:
    if missing != "open interest":
        parser.set_open_interest("BTCUSDT", Decimal("1"))
    if missing != "trade":
        feed(agg_trade())

    assert feed(mark_price()) == []


def test_only_mark_price_messages_produce_tickers(ready: BinanceParser, feed: Parse) -> None:
    feed(mark_price())
    ready.set_open_interest("BTCUSDT", Decimal("2"))

    [trade] = feed(agg_trade(p="96600"))

    assert isinstance(trade, Trade)


def test_unchanged_values_are_not_published_again(ready: BinanceParser, feed: Parse) -> None:
    feed(mark_price())

    assert feed(mark_price(E=EVENT_MS + 1000, p="96501")) == []


@pytest.mark.parametrize("source", ["mark price", "last price", "open interest"])
def test_a_change_in_any_source_shows_up_in_the_next_ticker(
    ready: BinanceParser, feed: Parse, source: str
) -> None:
    feed(mark_price())
    update: dict[str, Any] = {"E": EVENT_MS + 1000}
    if source == "mark price":
        update["p"] = "96700"
    elif source == "last price":
        feed(agg_trade(p="96700"))
    else:
        ready.set_open_interest("BTCUSDT", Decimal("96700"))

    [ticker] = feed(mark_price(**update))

    assert Decimal("96700") in (ticker.mark_price, ticker.last_price, ticker.open_interest)


def test_older_trade_does_not_move_the_last_price_back(ready: BinanceParser, feed: Parse) -> None:
    feed(agg_trade(p="96700", T=EVENT_MS + 500))
    feed(agg_trade(p="90000", T=EVENT_MS + 100))

    [ticker] = feed(mark_price())

    assert ticker.last_price == 96700


def test_symbols_keep_separate_state(ready: BinanceParser, feed: Parse) -> None:
    assert feed(mark_price(s="ETHUSDT")) == []


def test_reset_forgets_the_stream_but_keeps_polled_open_interest(
    ready: BinanceParser, feed: Parse
) -> None:
    feed(mark_price())

    ready.reset()

    assert feed(mark_price()) == []
    feed(agg_trade())
    assert len(feed(mark_price())) == 1


@pytest.mark.parametrize("reply", [{"result": None, "id": 1}, {"result": [], "id": 2}])
def test_service_replies_are_ignored(feed: Parse, reply: dict[str, Any]) -> None:
    assert feed(json.dumps(reply)) == []


def test_rejected_request_is_logged_as_error(feed: Parse) -> None:
    reply = {"error": {"code": 2, "msg": "Invalid request"}, "id": 1}

    with capture_logs() as logs:
        assert feed(json.dumps(reply)) == []

    [entry] = [e for e in logs if e["log_level"] == "error"]
    assert "Invalid request" in str(entry)


@pytest.mark.parametrize(
    ("raw", "stream"),
    [
        ("not json", "unknown"),
        ("[1]", "unknown"),
        ('{"foo": 1}', "unknown"),
        ('{"e": "kline", "s": "BTCUSDT"}', "kline"),
        ('{"e": "forceOrder"}', "forceOrder"),
        (agg_trade(p="abc"), "aggTrade"),
        (agg_trade(m="yes"), "aggTrade"),
        (agg_trade(a=None), "aggTrade"),
        (force_order(S="HOLD"), "forceOrder"),
        (mark_price(r=""), "markPriceUpdate"),
        (mark_price(i="-1"), "markPriceUpdate"),
    ],
)
def test_unreadable_message_becomes_a_dead_letter(feed: Parse, raw: str, stream: str) -> None:
    [dead] = feed(raw)

    assert isinstance(dead, DeadLetter)
    assert (dead.exchange, dead.stream, dead.payload) == ("binance", stream, raw)
    assert dead.error


def test_bad_mark_price_does_not_poison_the_state(ready: BinanceParser, feed: Parse) -> None:
    feed(mark_price())
    feed(mark_price(p="abc"))
    feed(agg_trade(p="96700"))

    [ticker] = feed(mark_price(E=EVENT_MS + 1000))

    assert ticker.mark_price == 96501
