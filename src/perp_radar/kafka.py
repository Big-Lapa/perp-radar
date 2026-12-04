import asyncio
from typing import Any, Literal, NamedTuple

from aiokafka import AIOKafkaProducer

from perp_radar.events import DeadLetter, Exchange, Liquidation, Ticker, Trade

TRADES = "md.trades"
TICKERS = "md.tickers"
LIQUIDATIONS = "md.liquidations"
DEAD_LETTERS = "md.dlq"
# filled by debezium from the outbox table
ALERTS = "alerts"

Item = Trade | Ticker | Liquidation | DeadLetter

_TOPICS: dict[type[Item], str] = {
    Trade: TRADES,
    Ticker: TICKERS,
    Liquidation: LIQUIDATIONS,
    DeadLetter: DEAD_LETTERS,
}


class Record(NamedTuple):
    topic: str
    key: bytes
    value: bytes


def to_record(item: Item) -> Record:
    key = item.exchange if isinstance(item, DeadLetter) else item.key
    return Record(_TOPICS[type(item)], key.encode(), item.model_dump_json().encode())


def exchange_of(key: bytes | None) -> Exchange | Literal["unknown"]:
    """The exchange an `exchange:symbol` key belongs to."""
    match (key or b"").partition(b":")[0]:
        case b"bybit":
            return "bybit"
        case b"binance":
            return "binance"
        case _:
            return "unknown"


class KafkaPublisher:
    """Sends without waiting for each acknowledgement.

    A failed delivery is raised from the next publish call.
    """

    def __init__(self, producer: AIOKafkaProducer) -> None:
        self._producer = producer
        self._failure: BaseException | None = None

    async def publish(self, item: Item) -> None:
        if self._failure is not None:
            raise self._failure
        record = to_record(item)
        delivery = await self._producer.send(record.topic, value=record.value, key=record.key)
        delivery.add_done_callback(self._check_delivery)

    def _check_delivery(self, delivery: "asyncio.Future[Any]") -> None:
        if not delivery.cancelled() and delivery.exception() is not None:
            self._failure = delivery.exception()
