"""Rebuilds bars from the topics and compares them with the database.

Run it with the ingestor stopped, about a minute after its last message. Only
data still within the topic retention can be rebuilt.
"""

import asyncio
import sys
from dataclasses import fields
from datetime import datetime

from aiokafka import AIOKafkaConsumer

from perp_radar.aggregator.bars import Bar, apply, minute_of, new_bar
from perp_radar.aggregator.consumer import TOPICS, decode
from perp_radar.config import Settings
from perp_radar.db import Database
from perp_radar.events import DeadLetter

BarKey = tuple[str, str, datetime]


async def rebuild(settings: Settings) -> dict[BarKey, Bar]:
    # without a group a subscribed consumer gets every partition of the topics
    consumer = AIOKafkaConsumer(
        *TOPICS,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    await consumer.start()
    try:
        # the assignment appears shortly after start, once topic metadata arrives
        async with asyncio.timeout(30):
            # aiokafka offers nothing to await here
            while {p.topic for p in consumer.assignment()} != set(TOPICS):  # noqa: ASYNC110
                await asyncio.sleep(0.1)
        partitions = sorted(consumer.assignment())
        ends = await consumer.end_offsets(partitions)
        pending = {p for p in partitions if await consumer.position(p) < ends[p]}
        rebuilt: dict[BarKey, Bar] = {}
        while pending:
            batches = await consumer.getmany(*pending, timeout_ms=1000)
            for partition, messages in batches.items():
                for message in messages:
                    if message.offset >= ends[partition]:
                        break
                    event = decode(message, datetime.now().astimezone())
                    if isinstance(event, DeadLetter):
                        continue
                    key = (event.exchange, event.symbol, minute_of(event.event_time))
                    rebuilt[key] = apply(rebuilt.get(key) or new_bar(*key), event, message.offset)
            pending = {p for p in pending if await consumer.position(p) < ends[p]}
        return rebuilt
    finally:
        await consumer.stop()


async def verify() -> int:
    settings = Settings()
    rebuilt = await rebuild(settings)
    database = Database(settings.database_url)
    problems = 0
    try:
        for key, expected in sorted(rebuilt.items()):
            stored = await database.load_bar(*key)
            if stored == expected:
                continue
            problems += 1
            if stored is None:
                print("missing:", *key)
                continue
            for field in fields(Bar):
                want, got = getattr(expected, field.name), getattr(stored, field.name)
                if want != got:
                    print("differs:", *key, f"{field.name}: rebuilt {want}, stored {got}")
    finally:
        await database.close()
    print(f"{len(rebuilt)} bars rebuilt from kafka, {problems} do not match the database")
    # comparing nothing proves nothing
    return 1 if problems or not rebuilt else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(verify()))
