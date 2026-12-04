from decimal import Decimal
from typing import Any

from perp_radar.events import Ticker, Trade
from perp_radar.ingestor.binance import BinanceParser
from perp_radar.ingestor.client import BinanceIngestor
from tests.binance import agg_trade, mark_price
from tests.test_client import FakeSocket, Harness, dropped, run_until


def ingestor(harness: Harness, parser: BinanceParser, **overrides: Any) -> BinanceIngestor:
    options: dict[str, Any] = {
        "symbols": ["BTCUSDT", "ETHUSDT"],
        "parser": parser,
        "connect": harness.connect,
        "publish": harness.publish,
        "delay": harness.delay,
        "silence_timeout": 10.0,
    }
    return BinanceIngestor(**options | overrides)


async def test_subscribes_once_for_all_symbols_and_publishes() -> None:
    socket = FakeSocket(agg_trade())
    harness = Harness(socket)

    await run_until(ingestor(harness, BinanceParser()), lambda: len(harness.published) == 1)

    # binance accepts unknown streams silently, so one request is enough
    [request] = socket.sent
    assert request["method"] == "SUBSCRIBE"
    assert len(request["params"]) == 6
    assert isinstance(harness.published[0], Trade)


async def test_reconnects_resubscribes_and_forgets_stream_state() -> None:
    parser = BinanceParser()
    parser.set_open_interest("BTCUSDT", Decimal("1"))
    first = FakeSocket(agg_trade(), mark_price(), dropped())
    second = FakeSocket(mark_price(p="97000"), agg_trade())
    harness = Harness(first, second)

    await run_until(ingestor(harness, parser), lambda: len(harness.published) == 3)

    assert second.sent[0]["method"] == "SUBSCRIBE"
    assert [type(item) for item in harness.published] == [Trade, Ticker, Trade]
    assert harness.attempts == [0]


async def test_silent_connection_is_replaced() -> None:
    silent, healthy = FakeSocket(), FakeSocket(agg_trade())
    harness = Harness(silent, healthy)

    await run_until(
        ingestor(harness, BinanceParser(), silence_timeout=0.05),
        lambda: len(harness.published) >= 1,
    )

    assert silent.closed


async def test_every_lost_connection_is_reported() -> None:
    harness = Harness(OSError("refused"), FakeSocket(dropped()), FakeSocket(agg_trade()))
    lost: list[None] = []

    await run_until(
        ingestor(harness, BinanceParser(), on_disconnect=lambda: lost.append(None)),
        lambda: len(harness.published) == 1,
    )

    assert len(lost) == 2


async def test_bybit_reports_lost_connections_too() -> None:
    from tests.conftest import trade_message

    harness = Harness(FakeSocket(dropped()), FakeSocket(trade_message()))
    lost: list[None] = []

    await run_until(
        harness.ingestor(on_disconnect=lambda: lost.append(None)),
        lambda: len(harness.published) == 1,
    )

    assert len(lost) == 1
