import asyncio
from datetime import timedelta
from typing import Any, NamedTuple

import pytest
from prometheus_client import CollectorRegistry

from perp_radar import kafka
from perp_radar.events import Alert, DeadLetter
from perp_radar.notifier.consumer import NotifierService, retry_delay
from perp_radar.notifier.telegram import Rejected, RetryLater, format_alert
from tests.alerting import alert
from tests.market import Clock, at


class TopicPartition(NamedTuple):
    topic: str
    partition: int


class Message(NamedTuple):
    topic: str
    partition: int
    offset: int
    key: bytes | None
    value: bytes | None


def message(item: Alert, offset: int = 0) -> Message:
    return Message(kafka.ALERTS, 0, offset, item.key.encode(), item.model_dump_json().encode())


class FakeConsumer:
    def __init__(self, calls: list[str]) -> None:
        self.calls = calls
        self.batch: list[Message] = []
        self.commits: list[int] = []

    async def getmany(self, *, timeout_ms: int) -> dict[TopicPartition, list[Message]]:
        batch, self.batch = self.batch, []
        return {TopicPartition(kafka.ALERTS, 0): batch} if batch else {}

    async def commit(self, offsets: dict[Any, int]) -> None:
        self.calls.append("commit")
        [offset] = offsets.values()
        self.commits.append(offset)


class Harness:
    def __init__(self, *failures: Exception) -> None:
        self.calls: list[str] = []
        self.clock = Clock(90)
        self.consumer = FakeConsumer(self.calls)
        self.failures = list(failures)
        self.sent: list[str] = []
        self.dead: list[DeadLetter] = []
        self.pauses: list[float] = []
        self.registry = CollectorRegistry()
        self.service = NotifierService(
            consumer=self.consumer,
            sender=self,
            publish=self.publish,
            clock=self.clock,
            sleep=self.sleep,
            max_age=timedelta(hours=1),
            delays=lambda attempt: attempt * 10,
            registry=self.registry,
        )

    async def send(self, text: str) -> None:
        if self.failures:
            raise self.failures.pop(0)
        self.calls.append("send")
        self.sent.append(text)

    async def publish(self, letter: DeadLetter) -> None:
        self.calls.append("dead letter")
        self.dead.append(letter)

    async def sleep(self, seconds: float) -> None:
        self.pauses.append(seconds)
        self.clock.now += timedelta(seconds=seconds)

    async def step(self, *batch: Message) -> None:
        self.consumer.batch = list(batch)
        await self.service.step()

    def counted(self, result: str) -> float:
        return self.registry.get_sample_value("notifier_alerts_total", {"result": result}) or 0


async def test_offset_is_committed_after_telegram_accepted() -> None:
    harness = Harness()

    await harness.step(message(alert(), 7))

    assert harness.sent == [format_alert(alert())]
    assert harness.calls == ["send", "commit"]
    assert harness.consumer.commits == [8]
    assert harness.counted("sent") == 1


async def test_every_alert_is_committed_on_its_own() -> None:
    harness = Harness()

    await harness.step(message(alert("funding"), 0), message(alert("basis"), 1))

    assert harness.calls == ["send", "commit", "send", "commit"]
    assert harness.consumer.commits == [1, 2]


async def test_failed_sends_are_repeated_with_growing_pauses() -> None:
    harness = Harness(RetryLater("502"), RetryLater("502"))

    await harness.step(message(alert()))

    assert harness.pauses == [10, 20]
    assert harness.calls == ["send", "commit"]


async def test_rate_limit_pause_comes_from_telegram() -> None:
    harness = Harness(RetryLater("429", delay=33))

    await harness.step(message(alert()))

    assert harness.pauses == [33]


async def test_nothing_is_committed_while_an_alert_is_unsent() -> None:
    harness = Harness(RetryLater("401"))

    async def stop(seconds: float) -> None:
        raise asyncio.CancelledError

    harness.service._sleep = stop

    with pytest.raises(asyncio.CancelledError):
        await harness.step(message(alert()))

    assert harness.consumer.commits == []


@pytest.mark.parametrize(("age", "sent"), [(3600, 1), (3601, 0)])
async def test_stale_alerts_are_dropped(age: int, sent: int) -> None:
    harness = Harness()
    harness.clock.now = at(age)

    await harness.step(message(alert()))

    assert len(harness.sent) == sent
    assert harness.consumer.commits == [1]
    assert harness.counted("stale") == 1 - sent


async def test_alert_that_grows_stale_while_retrying_is_given_up() -> None:
    harness = Harness(RetryLater("429", delay=4000))

    await harness.step(message(alert()))

    assert harness.sent == []
    assert harness.consumer.commits == [1]


async def test_rejected_message_goes_to_the_dead_letter_topic() -> None:
    harness = Harness(Rejected("Bad Request: message is too long"))

    await harness.step(message(alert("funding"), 0), message(alert("basis"), 1))

    [letter] = harness.dead
    assert (letter.exchange, letter.stream) == ("bybit", kafka.ALERTS)
    assert "message is too long" in letter.error
    assert Alert.model_validate_json(letter.payload) == alert("funding")
    assert harness.calls == ["dead letter", "commit", "send", "commit"]
    assert harness.counted("rejected") == 1


@pytest.mark.parametrize("value", [b"not json", b'{"rule": "funding"}', None])
async def test_unreadable_record_goes_to_the_dead_letter_topic(value: bytes | None) -> None:
    harness = Harness()

    await harness.step(Message(kafka.ALERTS, 0, 0, b"binance:BTCUSDT", value))

    [letter] = harness.dead
    assert letter.exchange == "binance"
    assert harness.sent == []
    assert harness.consumer.commits == [1]


async def test_an_empty_poll_commits_nothing() -> None:
    harness = Harness()

    await harness.step()

    assert harness.calls == []


def test_pauses_double_up_to_a_minute() -> None:
    assert [retry_delay(attempt) for attempt in (1, 2, 3, 7, 50)] == [1, 2, 4, 60, 60]
