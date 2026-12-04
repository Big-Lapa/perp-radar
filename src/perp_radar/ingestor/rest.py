"""Exchange REST calls: rate limiting, open interest polling and reconciliation."""

import asyncio
import time
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, Protocol

import httpx
import structlog

from perp_radar.events import Ticker
from perp_radar.ingestor.parsing import BAD_DATA, to_non_negative, to_positive

log = structlog.get_logger()

Sleep = Callable[[float], Awaitable[None]]

# 418 is how binance announces a temporary ban
_RATE_LIMITED = (418, 429)
_DEFAULT_RETRY_AFTER = 60.0
# float refills may land a hair below the requested weight
_EPSILON = 1e-9


class RestError(Exception):
    pass


class TokenBucket:
    def __init__(
        self,
        per_minute: int,
        *,
        clock: Callable[[], float] = time.monotonic,
        sleep: Sleep = asyncio.sleep,
    ) -> None:
        self._capacity = float(per_minute)
        self._rate = per_minute / 60
        self._clock = clock
        self._sleep = sleep
        self._tokens = self._capacity
        self._updated = clock()
        self._lock = asyncio.Lock()

    async def acquire(self, weight: int) -> None:
        if weight > self._capacity:
            raise ValueError(f"weight {weight} can never fit into {self._capacity:.0f} per minute")
        async with self._lock:
            while True:
                now = self._clock()
                refill = (now - self._updated) * self._rate
                self._tokens = min(self._capacity, self._tokens + refill)
                self._updated = now
                if self._tokens >= weight - _EPSILON:
                    self._tokens -= weight
                    return
                await self._sleep((weight - self._tokens) / self._rate)


class RestClient:
    def __init__(
        self,
        http: httpx.AsyncClient,
        bucket: TokenBucket,
        *,
        sleep: Sleep = asyncio.sleep,
        attempts: int = 3,
    ) -> None:
        self._http = http
        self._bucket = bucket
        self._sleep = sleep
        self._attempts = attempts
        # held while the exchange asks us to back off, so nothing else gets through
        self._gate = asyncio.Lock()

    async def get_json(self, path: str, params: dict[str, str], *, weight: int) -> Any:
        for _ in range(self._attempts):
            async with self._gate:
                await self._bucket.acquire(weight)
            try:
                response = await self._http.get(path, params=params)
                if response.status_code in _RATE_LIMITED:
                    await self._back_off(response)
                    continue
                response.raise_for_status()
                return response.json()
            except (httpx.HTTPError, ValueError) as error:
                raise RestError(f"{path}: {error!r}") from error
        raise RestError(f"{path}: still rate limited after {self._attempts} attempts")

    async def _back_off(self, response: httpx.Response) -> None:
        try:
            delay = float(response.headers.get("Retry-After", _DEFAULT_RETRY_AFTER))
        except ValueError:
            delay = _DEFAULT_RETRY_AFTER
        log.warning("rate limited", status=response.status_code, retry_after=delay)
        async with self._gate:
            await self._sleep(delay)


class ExchangeRest(Protocol):
    async def open_interest(self, symbol: str) -> Decimal: ...

    async def last_price(self, symbol: str) -> Decimal: ...


class BinanceRest:
    def __init__(self, client: RestClient) -> None:
        self._client = client

    async def open_interest(self, symbol: str) -> Decimal:
        body = await self._get("/fapi/v1/openInterest", symbol)
        return _read(body, "openInterest", to_non_negative)

    async def last_price(self, symbol: str) -> Decimal:
        body = await self._get("/fapi/v1/ticker/price", symbol)
        return _read(body, "price", to_positive)

    async def _get(self, path: str, symbol: str) -> Any:
        return await self._client.get_json(path, {"symbol": symbol}, weight=1)


class BybitRest:
    def __init__(self, client: RestClient) -> None:
        self._client = client

    async def open_interest(self, symbol: str) -> Decimal:
        return _read(await self._ticker(symbol), "openInterest", to_non_negative)

    async def last_price(self, symbol: str) -> Decimal:
        return _read(await self._ticker(symbol), "lastPrice", to_positive)

    async def _ticker(self, symbol: str) -> Any:
        params = {"category": "linear", "symbol": symbol}
        body = await self._client.get_json("/v5/market/tickers", params, weight=1)
        # errors come back with status 200 and a non zero code
        try:
            if body["retCode"] != 0:
                raise RestError(f"bybit: {body.get('retMsg')}")
            return body["result"]["list"][0]
        except (*BAD_DATA, IndexError) as error:
            raise RestError(f"bybit: unexpected answer: {error!r}") from error


def _read(body: Any, field: str, convert: Callable[[Any], Decimal]) -> Decimal:
    try:
        return convert(body[field])
    except BAD_DATA as error:
        raise RestError(f"unexpected answer: {error!r}") from error


def _now() -> datetime:
    return datetime.now(UTC)


class OpenInterestPoller:
    def __init__(
        self,
        rest: ExchangeRest,
        symbols: Sequence[str],
        apply: Callable[[str, Decimal], None],
        *,
        clock: Callable[[], datetime] = _now,
        stale_after: timedelta = timedelta(seconds=60),
    ) -> None:
        self._rest = rest
        self._apply = apply
        self._clock = clock
        self._stale_after = stale_after
        self._updated = {symbol: clock() for symbol in symbols}

    async def poll(self) -> None:
        for symbol in self._updated:
            try:
                value = await self._rest.open_interest(symbol)
            except RestError as error:
                log.warning("open interest poll failed", symbol=symbol, error=str(error))
                continue
            self._apply(symbol, value)
            self._updated[symbol] = self._clock()

    def stale(self) -> list[str]:
        now = self._clock()
        return [s for s, updated in self._updated.items() if now - updated > self._stale_after]


@dataclass(frozen=True)
class Drift:
    symbol: str
    field: str
    stream: Decimal
    rest: Decimal
    relative: float


class Reconciler:
    """Compares the latest ticker of every symbol with what REST says."""

    def __init__(
        self,
        rest: ExchangeRest,
        symbols: Sequence[str],
        *,
        compare_open_interest: bool,
        threshold: float = 0.005,
    ) -> None:
        self._rest = rest
        self._symbols = list(symbols)
        self._compare_open_interest = compare_open_interest
        self._threshold = threshold
        self._latest: dict[str, Ticker] = {}

    def observe(self, ticker: Ticker) -> None:
        self._latest[ticker.symbol] = ticker

    async def run_once(self) -> list[Drift]:
        drifts: list[Drift] = []
        for symbol in self._symbols:
            if symbol not in self._latest:
                continue
            try:
                drifts += await self._compare(symbol)
            except RestError as error:
                log.warning("reconciliation failed", symbol=symbol, error=str(error))
        return drifts

    async def _compare(self, symbol: str) -> list[Drift]:
        price = await self._rest.last_price(symbol)
        # read after the request, so the stream value is as fresh as possible
        drifts = [_drift(symbol, "last_price", self._latest[symbol].last_price, price)]
        if drifts[0].relative > self._threshold:
            log.warning(
                "price differs from rest",
                symbol=symbol,
                stream=str(drifts[0].stream),
                rest=str(price),
            )
        if self._compare_open_interest:
            interest = await self._rest.open_interest(symbol)
            current = self._latest[symbol].open_interest
            drifts.append(_drift(symbol, "open_interest", current, interest))
        return drifts


def _drift(symbol: str, field: str, stream: Decimal, rest: Decimal) -> Drift:
    relative = float(abs(stream - rest) / rest) if rest else float(stream != rest)
    return Drift(symbol, field, stream, rest, relative)
