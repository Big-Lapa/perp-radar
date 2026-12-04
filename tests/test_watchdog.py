from datetime import timedelta

import pytest

from perp_radar.ingestor.watchdog import SymbolWatchdog
from tests.market import at


def watchdog(*symbols: str) -> SymbolWatchdog:
    return SymbolWatchdog(
        list(symbols or ["BTCUSDT"]), started_at=at(0), limit=timedelta(seconds=60)
    )


def feed(dog: SymbolWatchdog, seconds: float, symbol: str = "BTCUSDT") -> None:
    dog.seen(symbol, "trades", at(seconds))
    dog.seen(symbol, "tickers", at(seconds))


@pytest.mark.parametrize(("now", "silent"), [(60, False), (61, True)])
def test_symbol_that_never_spoke_is_silent_after_the_limit(now: float, silent: bool) -> None:
    assert bool(watchdog().check(at(now))) is silent


def test_each_stream_of_a_symbol_is_watched_on_its_own() -> None:
    dog = watchdog()
    dog.seen("BTCUSDT", "trades", at(100))

    assert dog.check(at(101)) == [("BTCUSDT", "tickers")]


def test_one_quiet_symbol_is_found_among_busy_ones() -> None:
    dog = watchdog("BTCUSDT", "NOSUCHUSDT")
    feed(dog, 50)

    assert dog.check(at(70)) == [("NOSUCHUSDT", "tickers"), ("NOSUCHUSDT", "trades")]


def test_silence_is_reported_once() -> None:
    dog = watchdog()
    dog.check(at(70))

    assert dog.check(at(80)) == []


def test_data_after_silence_is_reported_as_recovery() -> None:
    dog = watchdog()
    dog.check(at(70))

    assert dog.seen("BTCUSDT", "trades", at(71)) is True
    assert dog.seen("BTCUSDT", "trades", at(72)) is False
    assert dog.check(at(140)) == [("BTCUSDT", "trades")]


def test_unknown_symbol_is_ignored() -> None:
    dog = watchdog()

    assert dog.seen("DOGEUSDT", "trades", at(1)) is False
    assert ("DOGEUSDT", "trades") not in dog.check(at(100))
