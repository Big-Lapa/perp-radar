from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import UTC, date, datetime, timedelta
from typing import Any, Literal, Protocol

from aiokafka import TopicPartition

from perp_radar import kafka
from perp_radar.aggregator.bars import LiveState
from perp_radar.aggregator.engine import Aggregator, BarStore, Source
from perp_radar.events import DeadLetter, Exchange, Liquidation, Ticker, Trade

Event = Trade | Ticker | Liquidation

_MODELS: dict[str, type[Event]] = {
    kafka.TRADES: Trade,
    kafka.TICKERS: Ticker,
    kafka.LIQUIDATIONS: Liquidation,
}
TOPICS = list(_MODELS)

_POLL_MS = 1000
# a poll with nothing older than this means the end of the topics is reached
_FRESH = timedelta(seconds=10)


class Message(Protocol):
    @property
    def topic(self) -> str: ...
    @property
    def partition(self) -> int: ...
    @property
    def offset(self) -> int: ...
    @property
    def key(self) -> bytes | None: ...
    @property
    def value(self) -> bytes | None: ...


class Consumer(Protocol):
    async def getmany(self, *, timeout_ms: int) -> Mapping[Any, Sequence[Message]]: ...

    async def commit(self, offsets: dict[Any, int]) -> None: ...


class Store(BarStore, Protocol):
    async def save_live(self, states: Sequence[LiveState]) -> None: ...

    async def refresh_stats(self, symbols: set[tuple[str, str]]) -> None: ...

    async def maintain_partitions(self, today: date) -> None: ...


def decode(message: Message, received_at: datetime) -> Event | DeadLetter:
    value = message.value or b""
    model = _MODELS.get(message.topic)
    if model is None:
        error = "unknown topic"
    else:
        try:
            return model.model_validate_json(value)
        except ValueError as invalid:
            error = str(invalid)
    return DeadLetter(
        exchange=_exchange_of(message.key),
        stream=message.topic,
        payload=value.decode(errors="replace"),
        error=error,
        received_at=received_at,
    )


def _exchange_of(key: bytes | None) -> Exchange | Literal["unknown"]:
    match (key or b"").partition(b":")[0]:
        case b"bybit":
            return "bybit"
        case b"binance":
            return "binance"
        case _:
            return "unknown"


def _now() -> datetime:
    return datetime.now(UTC)


class AggregatorService:
    def __init__(
        self,
        *,
        consumer: Consumer,
        aggregator: Aggregator,
        store: Store,
        publish: Callable[[DeadLetter], Awaitable[None]],
        clock: Callable[[], datetime] = _now,
        live_interval: timedelta = timedelta(seconds=2),
    ) -> None:
        self._consumer = consumer
        self._aggregator = aggregator
        self._store = store
        self._publish = publish
        self._clock = clock
        self._live_interval = live_interval
        self._live_written: datetime | None = None
        self._maintained: date | None = None
        self._committed: dict[tuple[str, int], int] = {}

    async def run(self) -> None:
        while True:
            await self.step()

    async def step(self) -> None:
        """One poll. Offsets are committed only after everything they cover is stored."""
        today = self._clock().date()
        if today != self._maintained:
            await self._store.maintain_partitions(today)
            self._maintained = today

        batches = await self._consumer.getmany(timeout_ms=_POLL_MS)
        letters: list[DeadLetter] = []
        caught_up = True
        for batch in batches.values():
            for message in batch:
                source = Source(message.topic, message.partition, message.offset)
                now = self._clock()
                decoded = decode(message, now)
                if isinstance(decoded, DeadLetter):
                    letters.append(decoded)
                    self._aggregator.skip(source)
                    continue
                caught_up = caught_up and now - decoded.event_time <= _FRESH
                late = await self._aggregator.add(decoded, source)
                if late is not None:
                    letters.append(late)

        saved = await self._aggregator.flush(caught_up=caught_up)
        if saved:
            await self._store.refresh_stats({(bar.exchange, bar.symbol) for bar in saved})
        await self._write_live()
        for letter in letters:
            await self._publish(letter)
        await self._commit()

    async def _write_live(self) -> None:
        now = self._clock()
        if self._live_written is not None and now - self._live_written < self._live_interval:
            return
        states = self._aggregator.take_live()
        if states:
            await self._store.save_live(states)
            self._live_written = now

    async def _commit(self) -> None:
        offsets = self._aggregator.commit_offsets()
        if not offsets or offsets == self._committed:
            return
        await self._consumer.commit(
            {TopicPartition(topic, partition): n for (topic, partition), n in offsets.items()}
        )
        self._committed = offsets
