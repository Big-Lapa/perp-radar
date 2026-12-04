"""Watches what goes through the ingestor and reports trouble to logs and metrics."""

from collections.abc import Callable, Sequence
from datetime import UTC, datetime, timedelta

import structlog

from perp_radar.events import DeadLetter, Ticker, Trade
from perp_radar.ingestor.client import Publish
from perp_radar.ingestor.gaps import OutageTracker, TradeGaps
from perp_radar.ingestor.metrics import Metrics
from perp_radar.ingestor.parsing import Parsed
from perp_radar.ingestor.rest import Drift, Reconciler
from perp_radar.ingestor.watchdog import Stream, SymbolWatchdog

log = structlog.get_logger()


def _now() -> datetime:
    return datetime.now(UTC)


class IngestMonitor:
    def __init__(
        self,
        *,
        exchange: str,
        symbols: Sequence[str],
        publish: Publish,
        metrics: Metrics,
        clock: Callable[[], datetime] = _now,
        silence_limit: timedelta = timedelta(seconds=60),
        reconciler: Reconciler | None = None,
    ) -> None:
        self._exchange = exchange
        self._symbols = list(symbols)
        self._publish = publish
        self._metrics = metrics
        self._clock = clock
        self._reconciler = reconciler
        self._gaps = TradeGaps()
        self._outages = OutageTracker()
        self._watchdog = SymbolWatchdog(symbols, started_at=clock(), limit=silence_limit)
        self._stale: set[str] = set()

    async def publish(self, item: Parsed) -> None:
        await self._publish(item)
        if isinstance(item, DeadLetter):
            self._metrics.dead_letters.inc()
            return
        self._metrics.message(type(item).__name__.lower())
        self._check_outage()
        if isinstance(item, Trade):
            self._check_gap(item)
            self._seen(item.symbol, "trades")
        elif isinstance(item, Ticker):
            if self._reconciler is not None:
                self._reconciler.observe(item)
            self._seen(item.symbol, "tickers")

    def disconnected(self) -> None:
        self._metrics.reconnects.inc()
        self._outages.lost()

    def check_silence(self) -> None:
        for symbol, stream in self._watchdog.check(self._clock()):
            self._metrics.silent(symbol, stream, True)
            log.warning("no data", exchange=self._exchange, symbol=symbol, stream=stream)

    def drifts(self, drifts: Sequence[Drift]) -> None:
        for drift in drifts:
            self._metrics.drift(drift.symbol, drift.field, drift.relative)

    def stale_open_interest(self, stale: Sequence[str]) -> None:
        for symbol in self._symbols:
            self._metrics.stale_open_interest(symbol, symbol in stale)
        for symbol in set(stale) - self._stale:
            log.warning("open interest is stale", exchange=self._exchange, symbol=symbol)
        self._stale = set(stale)

    def _check_outage(self) -> None:
        outage = self._outages.data(self._clock())
        if outage is None:
            return
        seconds = outage.total_seconds()
        self._metrics.outage_seconds.inc(seconds)
        log.warning("data gap around reconnect", exchange=self._exchange, seconds=seconds)

    def _check_gap(self, trade: Trade) -> None:
        gap = self._gaps.observe(trade)
        if gap is None:
            return
        self._metrics.trade_gaps.inc()
        self._metrics.missed_trades.inc(gap.count)
        log.warning(
            "trades missing",
            exchange=self._exchange,
            symbol=gap.symbol,
            first_missing=gap.first_missing,
            last_missing=gap.last_missing,
        )

    def _seen(self, symbol: str, stream: Stream) -> None:
        if self._watchdog.seen(symbol, stream, self._clock()):
            self._metrics.silent(symbol, stream, False)
            log.info("data is back", exchange=self._exchange, symbol=symbol, stream=stream)
