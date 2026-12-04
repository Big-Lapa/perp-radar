import asyncio
from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta
from decimal import Decimal
from itertools import count
from uuid import UUID

import pytest
from prometheus_client import CollectorRegistry

from perp_radar.alerts.rules import Minute, Thresholds
from perp_radar.alerts.runner import AlertRunner, SymbolStats
from perp_radar.db import StoreUnavailable
from perp_radar.events import Alert
from tests.alerting import history
from tests.market import MINUTE, Clock, at

HIGH = Decimal("0.001")
COOLDOWNS = {
    "basis": timedelta(hours=1),
    "funding": timedelta(hours=8),
    "liquidations": timedelta(minutes=30),
    "open_interest": timedelta(hours=1),
}


class FakeStore:
    def __init__(self) -> None:
        self.current: dict[str, SymbolStats] = {}
        self.minutes: dict[str, list[Minute]] = {}
        self.saved: list[Alert] = []
        self.history_calls: list[tuple[str, datetime, datetime]] = []
        self.failures = 0

    def publish(
        self, latest: datetime = MINUTE, *, funding: str = "0.001", symbol: str = "BTCUSDT"
    ) -> None:
        """What the aggregator leaves behind after closing the minute `latest`."""
        self.current[symbol] = SymbolStats("bybit", symbol, latest, None)
        self.minutes[symbol] = history(latest=latest, at={0: {"funding_rate": Decimal(funding)}})

    async def stats(self) -> Sequence[SymbolStats]:
        self._maybe_fail()
        return list(self.current.values())

    async def history(
        self, exchange: str, symbol: str, since: datetime, until: datetime
    ) -> Sequence[Minute]:
        self.history_calls.append((symbol, since, until))
        return [m for m in self.minutes[symbol] if since < m.ts <= until]

    async def last_fired(self, exchange: str, symbol: str) -> Mapping[str, datetime]:
        latest: dict[str, datetime] = {}
        for item in sorted(self.saved, key=lambda a: a.ts):
            if (item.exchange, item.symbol) == (exchange, symbol):
                latest[item.rule] = item.ts
        return latest

    async def save(self, alerts: Sequence[Alert]) -> None:
        self._maybe_fail()
        self.saved.extend(alerts)

    def _maybe_fail(self) -> None:
        if self.failures:
            self.failures -= 1
            raise StoreUnavailable("database is down")


def runner(
    store: FakeStore, clock: Clock, registry: CollectorRegistry | None = None
) -> AlertRunner:
    ids = count(1)
    return AlertRunner(
        store,
        thresholds=Thresholds(),
        cooldowns=COOLDOWNS,
        clock=clock,
        max_age=timedelta(minutes=5),
        new_id=lambda: UUID(int=next(ids)),
        registry=registry,
    )


async def test_a_fired_rule_is_saved_with_the_minute_it_saw() -> None:
    store = FakeStore()
    store.publish()

    fired = await runner(store, Clock(61)).step()

    assert fired == store.saved
    [alert] = store.saved
    assert (alert.id, alert.rule, alert.exchange, alert.symbol, alert.ts) == (
        UUID(int=1),
        "funding",
        "bybit",
        "BTCUSDT",
        MINUTE,
    )
    assert alert.values == {"funding_rate": HIGH}


async def test_a_day_of_history_is_read() -> None:
    store = FakeStore()
    store.publish()

    await runner(store, Clock(61)).step()

    assert store.history_calls == [("BTCUSDT", MINUTE - timedelta(hours=24), MINUTE)]


@pytest.mark.parametrize(("age", "expected"), [(300, 1), (301, 0)])
async def test_old_minutes_are_not_alerted_on(age: int, expected: int) -> None:
    store = FakeStore()
    store.publish()

    # the minute that starts at MINUTE is over sixty seconds later
    await runner(store, Clock(60 + age)).step()

    assert len(store.saved) == expected


async def test_a_minute_is_evaluated_once() -> None:
    store = FakeStore()
    store.publish(funding="0.0001")
    alerts = runner(store, Clock(61))

    await alerts.step()
    await alerts.step()

    assert len(store.history_calls) == 1


async def test_cooldown_is_measured_between_data_minutes() -> None:
    store = FakeStore()
    clock = Clock(61)
    alerts = runner(store, clock)
    store.publish()
    await alerts.step()

    for later, total in ((8 * 3600 - 60, 1), (8 * 3600, 2)):
        store.publish(at(later))
        clock.set(later + 61)
        await alerts.step()

        assert len(store.saved) == total


async def test_cooldown_survives_a_restart() -> None:
    store = FakeStore()
    store.publish()
    await runner(store, Clock(61)).step()

    store.publish(at(60))
    await runner(store, Clock(121)).step()

    assert len(store.saved) == 1


async def test_cooldown_of_one_symbol_does_not_silence_another() -> None:
    store = FakeStore()
    clock = Clock(61)
    alerts = runner(store, clock)
    store.publish()
    await alerts.step()

    store.publish(at(60))
    store.publish(at(60), symbol="ETHUSDT")
    clock.set(121)
    await alerts.step()

    assert [a.symbol for a in store.saved] == ["BTCUSDT", "ETHUSDT"]


async def test_cooldown_of_one_rule_does_not_silence_another() -> None:
    store = FakeStore()
    clock = Clock(61)
    alerts = runner(store, clock)
    store.publish()
    await alerts.step()

    store.publish(at(60))
    store.minutes["BTCUSDT"] = history(
        latest=at(60), at={0: {"funding_rate": HIGH, "basis": Decimal("0.002")}}
    )
    store.current["BTCUSDT"] = SymbolStats("bybit", "BTCUSDT", at(60), 4.0)
    clock.set(121)
    await alerts.step()

    assert [a.rule for a in store.saved] == ["funding", "basis"]


async def test_minute_whose_alert_could_not_be_saved_is_tried_again() -> None:
    store = FakeStore()
    store.publish()
    alerts = runner(store, Clock(61))

    async def broken(alerts: Sequence[Alert]) -> None:
        raise StoreUnavailable("database is down")

    working, store.save = store.save, broken  # type: ignore[method-assign]
    with pytest.raises(StoreUnavailable):
        await alerts.step()
    store.save = working  # type: ignore[method-assign]
    await alerts.step()

    assert len(store.saved) == 1


async def test_the_loop_outlives_an_unreachable_database() -> None:
    store = FakeStore()
    store.publish()
    store.failures = 2
    pauses: list[float] = []

    async def sleep(seconds: float) -> None:
        pauses.append(seconds)
        if len(pauses) == 3:
            raise asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        await runner(store, Clock(61)).run(interval=timedelta(seconds=5), sleep=sleep)

    assert pauses == [5, 5, 5]
    assert len(store.saved) == 1


async def test_fired_alerts_are_counted_by_rule() -> None:
    store = FakeStore()
    store.publish()
    registry = CollectorRegistry()

    await runner(store, Clock(61), registry).step()

    assert registry.get_sample_value("alerts_fired_total", {"rule": "funding"}) == 1
