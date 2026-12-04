import asyncio
from typing import Any

import pytest
from aiokafka.errors import KafkaTimeoutError

from perp_radar.kafka import KafkaPublisher, to_record
from tests.market import trade


class FakeProducer:
    def __init__(self) -> None:
        self.sent: list[tuple[str, bytes, bytes]] = []
        self.deliveries: list[asyncio.Future[Any]] = []

    async def send(self, topic: str, *, value: bytes, key: bytes) -> "asyncio.Future[Any]":
        self.sent.append((topic, key, value))
        delivery: asyncio.Future[Any] = asyncio.get_running_loop().create_future()
        self.deliveries.append(delivery)
        return delivery


async def settle() -> None:
    # done callbacks run on the next turn of the loop
    await asyncio.sleep(0)


async def test_item_is_sent_without_waiting_for_the_acknowledgement() -> None:
    producer = FakeProducer()
    item = trade(1)

    await KafkaPublisher(producer).publish(item)

    record = to_record(item)
    assert producer.sent == [(record.topic, record.key, record.value)]
    assert not producer.deliveries[0].done()


async def test_failed_delivery_is_raised_by_the_next_publish() -> None:
    producer = FakeProducer()
    publisher = KafkaPublisher(producer)
    await publisher.publish(trade(1))
    producer.deliveries[0].set_exception(KafkaTimeoutError())
    await settle()

    with pytest.raises(KafkaTimeoutError):
        await publisher.publish(trade(2))

    assert len(producer.sent) == 1


@pytest.mark.parametrize("outcome", ["delivered", "cancelled"])
async def test_other_outcomes_do_not_stop_publishing(outcome: str) -> None:
    producer = FakeProducer()
    publisher = KafkaPublisher(producer)
    await publisher.publish(trade(1))
    if outcome == "delivered":
        producer.deliveries[0].set_result(None)
    else:
        producer.deliveries[0].cancel()
    await settle()

    await publisher.publish(trade(2))

    assert len(producer.sent) == 2
