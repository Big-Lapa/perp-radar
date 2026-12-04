import argparse
import asyncio
import sys
from collections.abc import Callable, Coroutine, Sequence
from contextlib import suppress
from typing import Any

import httpx
from aiokafka import AIOKafkaProducer
from prometheus_client import REGISTRY, start_http_server

from perp_radar.config import Settings
from perp_radar.ingestor.binance import BinanceParser
from perp_radar.ingestor.client import (
    BinanceIngestor,
    BybitIngestor,
    StreamIngestor,
    websocket_connector,
)
from perp_radar.ingestor.metrics import Metrics
from perp_radar.ingestor.monitor import IngestMonitor
from perp_radar.ingestor.rest import (
    BinanceRest,
    BybitRest,
    ExchangeRest,
    OpenInterestPoller,
    Reconciler,
    RestClient,
    TokenBucket,
)
from perp_radar.kafka import KafkaPublisher
from perp_radar.logging import configure_logging

EXCHANGES = ("bybit", "binance")
_SILENCE_CHECK_SECONDS = 5
_OPEN_INTEREST_SECONDS = 10
_RECONCILE_SECONDS = 60


def parse_exchange(argv: Sequence[str]) -> str:
    parser = argparse.ArgumentParser(prog="python -m perp_radar.ingestor")
    parser.add_argument("exchange", choices=EXCHANGES)
    return str(parser.parse_args(argv).exchange)


async def every(seconds: float, job: Callable[[], Coroutine[Any, Any, None]]) -> None:
    while True:
        await asyncio.sleep(seconds)
        await job()


async def run(settings: Settings, exchange: str) -> None:
    is_bybit = exchange == "bybit"
    producer = AIOKafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        acks="all",
        enable_idempotence=True,
        linger_ms=20,
    )
    http = httpx.AsyncClient(
        base_url=settings.bybit_rest_url if is_bybit else settings.binance_rest_url, timeout=10
    )
    client = RestClient(http, TokenBucket(settings.rest_weight_per_minute))
    rest: ExchangeRest = BybitRest(client) if is_bybit else BinanceRest(client)
    # binance open interest only comes from REST, comparing it with itself is pointless
    reconciler = Reconciler(rest, settings.symbols, compare_open_interest=is_bybit)
    metrics = Metrics(REGISTRY, exchange)
    port = settings.bybit_metrics_port if is_bybit else settings.binance_metrics_port
    start_http_server(port, addr="127.0.0.1")

    await producer.start()
    try:
        monitor = IngestMonitor(
            exchange=exchange,
            symbols=settings.symbols,
            publish=KafkaPublisher(producer).publish,
            metrics=metrics,
            reconciler=reconciler,
        )

        async def check_silence() -> None:
            monitor.check_silence()

        async def reconcile() -> None:
            monitor.drifts(await reconciler.run_once())

        jobs = [
            every(_SILENCE_CHECK_SECONDS, check_silence),
            every(_RECONCILE_SECONDS, reconcile),
        ]
        ingestor: StreamIngestor
        if is_bybit:
            ingestor = BybitIngestor(
                symbols=settings.symbols,
                connect=websocket_connector(settings.bybit_ws_url),
                publish=monitor.publish,
                on_disconnect=monitor.disconnected,
            )
        else:
            parser = BinanceParser()
            poller = OpenInterestPoller(rest, settings.symbols, parser.set_open_interest)

            async def poll_open_interest() -> None:
                await poller.poll()
                monitor.stale_open_interest(poller.stale())

            # the first tickers should not wait for a whole interval
            await poll_open_interest()
            jobs.append(every(_OPEN_INTEREST_SECONDS, poll_open_interest))
            ingestor = BinanceIngestor(
                symbols=settings.symbols,
                parser=parser,
                connect=websocket_connector(settings.binance_ws_url),
                publish=monitor.publish,
                on_disconnect=monitor.disconnected,
            )

        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(ingestor.run())
            for job in jobs:
                tasks.create_task(job)
    finally:
        await producer.stop()
        await http.aclose()


def main() -> None:
    exchange = parse_exchange(sys.argv[1:])
    settings = Settings()
    configure_logging(settings.log_level)
    with suppress(KeyboardInterrupt):
        asyncio.run(run(settings, exchange))


if __name__ == "__main__":
    main()
