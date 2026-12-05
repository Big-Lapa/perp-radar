import asyncio
from collections.abc import Iterable
from contextlib import suppress
from datetime import timedelta

import structlog
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, ConsumerRebalanceListener, TopicPartition
from aiokafka.coordinator.assignors.range import RangePartitionAssignor

from perp_radar.aggregator.consumer import TOPICS, AggregatorService
from perp_radar.aggregator.engine import Aggregator
from perp_radar.config import Settings
from perp_radar.db import Database, upgrade
from perp_radar.events import DeadLetter
from perp_radar.kafka import to_record
from perp_radar.logging import configure_logging

GROUP = "aggregator"

log = structlog.get_logger()


class ForgetOnRebalance(ConsumerRebalanceListener):  # type: ignore[misc]
    def __init__(self, aggregator: Aggregator) -> None:
        self._aggregator = aggregator

    def on_partitions_revoked(self, revoked: Iterable[TopicPartition]) -> None:
        self._aggregator.reset()

    def on_partitions_assigned(self, assigned: Iterable[TopicPartition]) -> None:
        log.info("partitions assigned", count=len(list(assigned)))


async def run(settings: Settings) -> None:
    database = Database(settings.database_url, retention_days=settings.retention_days)
    consumer = AIOKafkaConsumer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group_id=GROUP,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        max_poll_records=5000,
        # gives one process the same partition number of every topic, and so all streams
        # of a symbol; the default spreads them out and processes overwrite each other's bars
        partition_assignment_strategy=[RangePartitionAssignor],
    )
    producer = AIOKafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers, acks="all", enable_idempotence=True
    )

    async def publish(letter: DeadLetter) -> None:
        record = to_record(letter)
        # acknowledged before the offset of the bad record is committed
        await producer.send_and_wait(record.topic, value=record.value, key=record.key)

    aggregator = Aggregator(
        database,
        grace=timedelta(seconds=settings.bar_grace_seconds),
        retention=timedelta(days=settings.retention_days),
    )
    await producer.start()
    try:
        consumer.subscribe(TOPICS, listener=ForgetOnRebalance(aggregator))
        await consumer.start()
        try:
            log.info("aggregator started", topics=TOPICS)
            await AggregatorService(
                consumer=consumer, aggregator=aggregator, store=database, publish=publish
            ).run()
        finally:
            await consumer.stop()
    finally:
        await producer.stop()
        await database.close()


def main() -> None:
    settings = Settings()
    configure_logging(settings.log_level)
    upgrade(settings.database_url)
    with suppress(KeyboardInterrupt):
        asyncio.run(run(settings))


if __name__ == "__main__":
    main()
