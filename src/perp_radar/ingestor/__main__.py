import asyncio
from contextlib import suppress

from aiokafka import AIOKafkaProducer

from perp_radar.config import Settings
from perp_radar.ingestor.client import BybitIngestor, websocket_connector
from perp_radar.kafka import KafkaPublisher
from perp_radar.logging import configure_logging


async def run(settings: Settings) -> None:
    producer = AIOKafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        acks="all",
        enable_idempotence=True,
        linger_ms=20,
    )
    await producer.start()
    try:
        ingestor = BybitIngestor(
            symbols=settings.symbols,
            connect=websocket_connector(settings.bybit_ws_url),
            publish=KafkaPublisher(producer).publish,
        )
        await ingestor.run()
    finally:
        await producer.stop()


def main() -> None:
    settings = Settings()
    configure_logging(settings.log_level)
    with suppress(KeyboardInterrupt):
        asyncio.run(run(settings))


if __name__ == "__main__":
    main()
