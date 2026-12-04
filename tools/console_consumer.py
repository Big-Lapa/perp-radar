"""Prints messages from the market data topics."""

import argparse
import asyncio
from contextlib import suppress

from aiokafka import AIOKafkaConsumer

from perp_radar import kafka
from perp_radar.config import Settings

ALL_TOPICS = [kafka.TRADES, kafka.TICKERS, kafka.LIQUIDATIONS, kafka.DEAD_LETTERS]


async def consume(topics: list[str], limit: int | None, from_beginning: bool) -> None:
    consumer = AIOKafkaConsumer(
        *topics,
        bootstrap_servers=Settings().kafka_bootstrap_servers,
        auto_offset_reset="earliest" if from_beginning else "latest",
        enable_auto_commit=False,
    )
    await consumer.start()
    try:
        count = 0
        async for message in consumer:
            key = (message.key or b"").decode()
            print(
                f"{message.topic}[{message.partition}] {key} {message.value.decode()}", flush=True
            )
            count += 1
            if count == limit:
                break
    finally:
        await consumer.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("topics", nargs="*", default=ALL_TOPICS, help="default: all md.* topics")
    parser.add_argument("--max", type=int, help="stop after this many messages")
    parser.add_argument("--from-beginning", action="store_true")
    args = parser.parse_args()
    with suppress(KeyboardInterrupt):
        asyncio.run(consume(args.topics, args.max, args.from_beginning))


if __name__ == "__main__":
    main()
