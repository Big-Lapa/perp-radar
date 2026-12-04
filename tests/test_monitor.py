from datetime import timedelta
from typing import Any

from prometheus_client import CollectorRegistry
from structlog.testing import capture_logs

from perp_radar.events import DeadLetter
from perp_radar.ingestor.metrics import Metrics
from perp_radar.ingestor.monitor import IngestMonitor
from perp_radar.ingestor.rest import Drift
from tests.market import Clock, at, ticker, trade


class Harness:
    def __init__(self) -> None:
        self.clock = Clock(0)
        self.registry = CollectorRegistry()
        self.published: list[Any] = []
        self.monitor = IngestMonitor(
            exchange="binance",
            symbols=["BTCUSDT"],
            publish=self.publish,
            metrics=Metrics(self.registry, "binance"),
            clock=self.clock,
            silence_limit=timedelta(seconds=60),
        )

    async def publish(self, item: Any) -> None:
        self.published.append(item)

    def value(self, name: str, **labels: str) -> float | None:
        return self.registry.get_sample_value(name, {"exchange": "binance"} | labels)


def binance(item: Any, **changes: Any) -> Any:
    return item.model_copy(update={"exchange": "binance"} | changes)


async def test_items_are_published_and_counted() -> None:
    harness = Harness()
    event = binance(trade(1))

    await harness.monitor.publish(event)
    await harness.monitor.publish(binance(ticker(1)))

    assert harness.published[0] == event
    assert harness.value("ingestor_messages_total", type="trade") == 1
    assert harness.value("ingestor_messages_total", type="ticker") == 1


async def test_dead_letters_are_counted() -> None:
    harness = Harness()

    await harness.monitor.publish(
        DeadLetter(exchange="binance", stream="x", payload="", error="bad", received_at=at(0))
    )

    assert harness.value("ingestor_dead_letters_total") == 1


async def test_trade_gap_is_logged_and_counted() -> None:
    harness = Harness()
    await harness.monitor.publish(binance(trade(1), trade_id="10"))

    with capture_logs() as logs:
        await harness.monitor.publish(binance(trade(2), trade_id="15"))

    [entry] = [e for e in logs if e["log_level"] == "warning"]
    assert (entry["symbol"], entry["first_missing"], entry["last_missing"]) == ("BTCUSDT", 11, 14)
    assert harness.value("ingestor_trade_gaps_total") == 1
    assert harness.value("ingestor_missed_trades_total") == 4


async def test_outage_is_logged_with_its_duration() -> None:
    harness = Harness()
    await harness.monitor.publish(binance(trade(1)))
    harness.monitor.disconnected()
    harness.clock.set(34)

    with capture_logs() as logs:
        await harness.monitor.publish(binance(ticker(34)))

    [entry] = [e for e in logs if e["log_level"] == "warning"]
    assert entry["seconds"] == 34
    assert harness.value("ingestor_reconnects_total") == 1
    assert harness.value("ingestor_outage_seconds_total") == 34


async def test_silent_stream_is_reported_and_cleared() -> None:
    harness = Harness()
    harness.clock.set(30)
    await harness.monitor.publish(binance(ticker(30)))
    harness.clock.set(61)

    with capture_logs() as logs:
        harness.monitor.check_silence()

    [entry] = [e for e in logs if e["log_level"] == "warning"]
    assert (entry["symbol"], entry["stream"]) == ("BTCUSDT", "trades")
    assert harness.value("ingestor_silent_stream", symbol="BTCUSDT", stream="trades") == 1

    await harness.monitor.publish(binance(trade(62)))

    assert harness.value("ingestor_silent_stream", symbol="BTCUSDT", stream="trades") == 0


def test_rest_findings_become_gauges() -> None:
    harness = Harness()

    harness.monitor.drifts([Drift("BTCUSDT", "last_price", 1, 2, 0.5)])  # type: ignore[arg-type]
    harness.monitor.stale_open_interest(["BTCUSDT"])

    assert harness.value("ingestor_rest_drift_ratio", symbol="BTCUSDT", field="last_price") == 0.5
    assert harness.value("ingestor_open_interest_stale", symbol="BTCUSDT") == 1

    harness.monitor.stale_open_interest([])

    assert harness.value("ingestor_open_interest_stale", symbol="BTCUSDT") == 0
