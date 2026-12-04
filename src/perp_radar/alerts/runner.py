"""Polls the aggregator's tables and records the rules that fire."""

import asyncio
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Protocol
from uuid import UUID, uuid4

import structlog
from prometheus_client import CollectorRegistry, Counter

from perp_radar.aggregator.bars import MINUTE
from perp_radar.alerts.rules import Minute, Snapshot, Thresholds, evaluate
from perp_radar.db import StoreUnavailable
from perp_radar.events import Alert, Exchange

_HISTORY = timedelta(hours=24)

log = structlog.get_logger()


@dataclass(frozen=True)
class SymbolStats:
    exchange: Exchange
    symbol: str
    # the newest minute the statistics cover
    stats_at: datetime
    basis_z: float | None


class AlertStore(Protocol):
    async def stats(self) -> Sequence[SymbolStats]: ...

    async def history(
        self, exchange: str, symbol: str, since: datetime, until: datetime
    ) -> Sequence[Minute]: ...

    async def last_fired(self, exchange: str, symbol: str) -> Mapping[str, datetime]: ...

    async def save(self, alerts: Sequence[Alert]) -> None: ...


def _now() -> datetime:
    return datetime.now(UTC)


class AlertRunner:
    def __init__(
        self,
        store: AlertStore,
        *,
        thresholds: Thresholds,
        cooldowns: Mapping[str, timedelta],
        clock: Callable[[], datetime] = _now,
        max_age: timedelta = timedelta(minutes=5),
        new_id: Callable[[], UUID] = uuid4,
        registry: CollectorRegistry | None = None,
    ) -> None:
        self._store = store
        self._thresholds = thresholds
        self._cooldowns = cooldowns
        self._clock = clock
        self._max_age = max_age
        self._new_id = new_id
        self._evaluated: dict[tuple[str, str], datetime] = {}
        self._fired = Counter(
            "alerts_fired",
            "Alerts saved, by rule",
            ["rule"],
            registry=registry or CollectorRegistry(),
        )

    async def run(
        self,
        *,
        interval: timedelta,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        while True:
            try:
                await self.step()
            except StoreUnavailable as error:
                log.warning("database unavailable", error=str(error))
            await sleep(interval.total_seconds())

    async def step(self) -> list[Alert]:
        fired: list[Alert] = []
        for stats in await self._store.stats():
            symbol = (stats.exchange, stats.symbol)
            if self._evaluated.get(symbol) == stats.stats_at:
                continue
            if self._clock() - (stats.stats_at + MINUTE) > self._max_age:
                continue
            fired += await self._check(stats)
            # only now, so a minute whose alerts were not saved is looked at again
            self._evaluated[symbol] = stats.stats_at
        return fired

    async def _check(self, stats: SymbolStats) -> list[Alert]:
        exchange, symbol, ts = stats.exchange, stats.symbol, stats.stats_at
        history = await self._store.history(exchange, symbol, ts - _HISTORY, ts)
        snapshot = Snapshot(exchange, symbol, ts, stats.basis_z, history)
        findings = evaluate(snapshot, self._thresholds)
        if not findings:
            return []
        last = await self._store.last_fired(exchange, symbol)
        alerts = [
            Alert(
                id=self._new_id(),
                rule=finding.rule,
                exchange=exchange,
                symbol=symbol,
                ts=ts,
                values=finding.values,
            )
            for finding in findings
            if finding.rule not in last or ts - last[finding.rule] >= self._cooldowns[finding.rule]
        ]
        if not alerts:
            return []
        await self._store.save(alerts)
        for alert in alerts:
            self._fired.labels(alert.rule).inc()
            log.info("alert fired", rule=alert.rule, exchange=exchange, symbol=symbol)
        return alerts
