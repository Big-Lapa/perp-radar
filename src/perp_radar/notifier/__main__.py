import asyncio
from contextlib import suppress
from datetime import timedelta

import httpx
import structlog
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from prometheus_client import REGISTRY, start_http_server

from perp_radar import kafka
from perp_radar.config import Settings
from perp_radar.events import DeadLetter
from perp_radar.logging import configure_logging
from perp_radar.notifier.consumer import NotifierService
from perp_radar.notifier.telegram import Telegram, credentials

GROUP = "notifier"
_SEND_TIMEOUT = 10

log = structlog.get_logger()


async def run(settings: Settings, token: str, chat_id: str) -> None:
    max_age = timedelta(seconds=settings.telegram_max_age_seconds)
    consumer = AIOKafkaConsumer(
        kafka.ALERTS,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group_id=GROUP,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        max_poll_records=1,
        # one alert may be retried until it is stale; the group must not give up on us first
        max_poll_interval_ms=int((max_age.total_seconds() + 600) * 1000),
    )
    producer = AIOKafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers, acks="all", enable_idempotence=True
    )

    async def publish(letter: DeadLetter) -> None:
        record = kafka.to_record(letter)
        await producer.send_and_wait(record.topic, value=record.value, key=record.key)

    async with httpx.AsyncClient(
        base_url=settings.telegram_api_url, timeout=_SEND_TIMEOUT
    ) as client:
        await producer.start()
        try:
            await consumer.start()
            try:
                log.info("notifier started", topic=kafka.ALERTS)
                await NotifierService(
                    consumer=consumer,
                    sender=Telegram(client, token=token, chat_id=chat_id),
                    publish=publish,
                    max_age=max_age,
                    registry=REGISTRY,
                ).run()
            finally:
                await consumer.stop()
        finally:
            await producer.stop()


def main() -> None:
    settings = Settings()
    configure_logging(settings.log_level)
    try:
        token, chat_id = credentials(settings)
    except ValueError as missing:
        raise SystemExit(str(missing)) from None
    start_http_server(settings.notifier_metrics_port, addr="127.0.0.1")
    with suppress(KeyboardInterrupt):
        asyncio.run(run(settings, token, chat_id))


if __name__ == "__main__":
    main()
