"""Decides which bars to write and which offsets are safe to commit."""

from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import NamedTuple, Protocol

from perp_radar.aggregator.bars import (
    MINUTE,
    Bar,
    LiveState,
    apply,
    basis_of,
    minute_of,
    new_bar,
)
from perp_radar.events import DeadLetter, Liquidation, Ticker, Trade

Symbol = tuple[str, str]
Partition = tuple[str, int]
BarKey = tuple[str, str, datetime]


class Source(NamedTuple):
    topic: str
    partition: int
    offset: int


class BarStore(Protocol):
    async def load_bar(self, exchange: str, symbol: str, ts: datetime) -> Bar | None: ...

    async def save_bars(self, bars: Sequence[Bar]) -> None: ...


@dataclass
class _Held:
    bar: Bar
    # first offset per partition that is in memory but not in the database yet
    unsaved: dict[Partition, int] = field(default_factory=dict)


def _now() -> datetime:
    return datetime.now(UTC)


class Aggregator:
    """Keeps bars in memory until their minute is over.

    A minute is over when events of the symbol have moved past it by the grace
    period, or by the wall clock once the topics are read to the end. Anything
    arriving afterwards is merged into the stored bar.
    """

    def __init__(
        self,
        store: BarStore,
        *,
        clock: Callable[[], datetime] = _now,
        grace: timedelta = timedelta(seconds=5),
        idle_after: timedelta = timedelta(seconds=30),
        late_after: timedelta = timedelta(hours=1),
        retention: timedelta = timedelta(days=90),
    ) -> None:
        self._store = store
        self._clock = clock
        self._grace = grace
        self._idle_after = idle_after
        self._late_after = late_after
        self._retention = retention
        self.reset()

    def reset(self) -> None:
        """Forgets everything not yet written; it will be read from kafka again."""
        self._bars: dict[BarKey, _Held] = {}
        self._next: dict[Partition, int] = {}
        self._symbol_time: dict[Symbol, datetime] = {}
        self._stream_time: dict[tuple[str, str, str], datetime] = {}
        self._live: dict[Symbol, LiveState] = {}
        self._live_changed: set[Symbol] = set()

    async def add(self, event: Trade | Ticker | Liquidation, source: Source) -> DeadLetter | None:
        partition = (source.topic, source.partition)
        symbol = (event.exchange, event.symbol)
        key = (*symbol, minute_of(event.event_time))

        held = self._bars.get(key)
        if held is None:
            stored = await self._store.load_bar(*key)
            held = _Held(stored or new_bar(*key))

        stream = (*symbol, source.topic)
        stream_time = max(self._stream_time.get(stream, event.event_time), event.event_time)
        self._stream_time[stream] = stream_time
        self._symbol_time[symbol] = max(
            self._symbol_time.get(symbol, event.event_time), event.event_time
        )
        if isinstance(event, Ticker):
            self._update_live(event)

        letter = None
        updated = apply(held.bar, event, source.offset)
        # a replayed event leaves the bar untouched and is never reported as late
        if updated is not held.bar:
            if self._too_late(key[2], stream_time):
                letter = DeadLetter(
                    exchange=event.exchange,
                    stream=source.topic,
                    payload=event.model_dump_json(),
                    error="late",
                    received_at=self._clock(),
                )
            else:
                held.bar = updated
                held.unsaved.setdefault(partition, source.offset)
                self._bars[key] = held
        self._next[partition] = source.offset + 1
        return letter

    def skip(self, source: Source) -> None:
        """Marks a record that will never reach a bar as dealt with."""
        self._next[source.topic, source.partition] = source.offset + 1

    async def flush(self, *, caught_up: bool) -> list[Bar]:
        now = self._clock()
        finished = [key for key in self._bars if self._is_over(key, now, caught_up)]
        changed = [self._bars[key].bar for key in finished if self._bars[key].unsaved]
        if changed:
            await self._store.save_bars(changed)
        for key in finished:
            del self._bars[key]
        return changed

    def commit_offsets(self) -> dict[Partition, int]:
        """Next offset to read per partition, never past anything unwritten."""
        offsets = dict(self._next)
        for held in self._bars.values():
            for partition, first in held.unsaved.items():
                offsets[partition] = min(offsets.get(partition, first), first)
        return offsets

    def take_live(self) -> list[LiveState]:
        states = [self._live[symbol] for symbol in sorted(self._live_changed)]
        self._live_changed.clear()
        return states

    def _is_over(self, key: BarKey, now: datetime, caught_up: bool) -> bool:
        exchange, symbol, ts = key
        end = ts + MINUTE
        reached = self._symbol_time.get((exchange, symbol))
        if reached is not None and reached >= end + self._grace:
            return True
        return caught_up and now >= end + self._idle_after

    def _too_late(self, ts: datetime, stream_time: datetime) -> bool:
        # measured within one stream: during a backlog topics drift hours apart
        if stream_time - (ts + MINUTE) > self._late_after:
            return True
        # its partition is already dropped
        return ts.date() < (self._clock() - self._retention).date()

    def _update_live(self, ticker: Ticker) -> None:
        symbol = (ticker.exchange, ticker.symbol)
        current = self._live.get(symbol)
        if current is not None and ticker.event_time < current.updated_at:
            return
        self._live[symbol] = LiveState(
            exchange=ticker.exchange,
            symbol=ticker.symbol,
            price=ticker.last_price,
            mark_price=ticker.mark_price,
            index_price=ticker.index_price,
            basis=basis_of(ticker.mark_price, ticker.index_price),
            funding_rate=ticker.funding_rate,
            open_interest=ticker.open_interest,
            updated_at=ticker.event_time,
        )
        self._live_changed.add(symbol)
