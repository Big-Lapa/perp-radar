"""Delivers the alerts topic to telegram, at least once."""

import asyncio
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import Protocol

import structlog
from aiokafka import TopicPartition
from prometheus_client import CollectorRegistry, Counter

from perp_radar import kafka
from perp_radar.aggregator.consumer import Consumer, Message
from perp_radar.events import Alert, DeadLetter
from perp_radar.notifier.telegram import Rejected, RetryLater, format_alert

_POLL_MS = 1000
_MAX_DELAY = 60

log = structlog.get_logger()


class Sender(Protocol):
    async def send(self, text: str) -> None: ...


def retry_delay(attempt: int) -> float:
    return float(min(_MAX_DELAY, 2 ** (attempt - 1)))


def _now() -> datetime:
    return datetime.now(UTC)


class NotifierService:
    def __init__(
        self,
        *,
        consumer: Consumer,
        sender: Sender,
        publish: Callable[[DeadLetter], Awaitable[None]],
        clock: Callable[[], datetime] = _now,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        max_age: timedelta = timedelta(hours=1),
        delays: Callable[[int], float] = retry_delay,
        registry: CollectorRegistry | None = None,
    ) -> None:
        self._consumer = consumer
        self._sender = sender
        self._publish = publish
        self._clock = clock
        self._sleep = sleep
        self._max_age = max_age
        self._delays = delays
        self._handled = Counter(
            "notifier_alerts",
            "Alerts taken off the topic, by what happened to them",
            ["result"],
            registry=registry or CollectorRegistry(),
        )

    async def run(self) -> None:
        while True:
            await self.step()

    async def step(self) -> None:
        batches = await self._consumer.getmany(timeout_ms=_POLL_MS)
        for batch in batches.values():
            for message in batch:
                await self._deliver(message)
                partition = TopicPartition(message.topic, message.partition)
                await self._consumer.commit({partition: message.offset + 1})

    async def _deliver(self, message: Message) -> None:
        try:
            alert = Alert.model_validate_json(message.value or b"")
            text = format_alert(alert)
        except (ValueError, KeyError) as invalid:
            await self._reject(message, repr(invalid))
            return
        attempt = 0
        while True:
            left = self._max_age - (self._clock() - alert.ts)
            if left < timedelta():
                log.warning("alert too old to send", id=str(alert.id), text=text)
                self._handled.labels("stale").inc()
                return
            try:
                await self._sender.send(text)
            except Rejected as refusal:
                await self._reject(message, str(refusal))
                return
            except RetryLater as failure:
                attempt += 1
                delay = self._delays(attempt) if failure.delay is None else failure.delay
                log.warning("send failed", reason=str(failure), retry_in=delay)
                # never sleep far past the moment the alert stops being worth sending
                await self._sleep(min(delay, left.total_seconds() + 1))
                continue
            self._handled.labels("sent").inc()
            return

    async def _reject(self, message: Message, error: str) -> None:
        log.error("alert rejected", error=error)
        await self._publish(
            DeadLetter(
                exchange=kafka.exchange_of(message.key),
                stream=message.topic,
                payload=(message.value or b"").decode(errors="replace"),
                error=error,
                received_at=self._clock(),
            )
        )
        self._handled.labels("rejected").inc()
