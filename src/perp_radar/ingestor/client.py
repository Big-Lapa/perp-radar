import asyncio
import json
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Sequence
from contextlib import AbstractAsyncContextManager, aclosing, asynccontextmanager, suppress
from datetime import UTC, datetime
from typing import Protocol

import structlog
from websockets.asyncio.client import connect as ws_connect
from websockets.exceptions import WebSocketException

from perp_radar.ingestor import binance, bybit
from perp_radar.ingestor.backoff import backoff_delay
from perp_radar.ingestor.parsing import Parsed

log = structlog.get_logger()

# TimeoutError is an OSError, so silence and handshake timeouts are covered too
_CONNECTION_ERRORS = (OSError, WebSocketException)


class Socket(Protocol):
    async def send(self, message: str) -> None: ...

    async def recv(self) -> str: ...


class Parser(Protocol):
    def parse(self, raw: str, received_at: datetime) -> list[Parsed]: ...

    def reset(self) -> None: ...


Connect = Callable[[], AbstractAsyncContextManager[Socket]]
Publish = Callable[[Parsed], Awaitable[None]]


def websocket_connector(url: str) -> Connect:
    @asynccontextmanager
    async def connect() -> AsyncIterator[Socket]:
        async with ws_connect(url) as websocket:

            class TextSocket:
                async def send(self, message: str) -> None:
                    await websocket.send(message)

                async def recv(self) -> str:
                    return await websocket.recv(decode=True)

            yield TextSocket()

    return connect


def _ignore() -> None:
    pass


class StreamIngestor:
    """Keeps one subscription alive and publishes whatever the parser makes of it."""

    def __init__(
        self,
        *,
        exchange: str,
        parser: Parser,
        subscriptions: Sequence[str],
        connect: Connect,
        publish: Publish,
        delay: Callable[[int], float] = backoff_delay,
        ping: str | None = None,
        ping_interval: float = 20.0,
        silence_timeout: float = 45.0,
        on_disconnect: Callable[[], None] = _ignore,
    ) -> None:
        self._exchange = exchange
        self._parser = parser
        self._subscriptions = list(subscriptions)
        self._connect = connect
        self._publish = publish
        self._delay = delay
        self._ping_message = ping
        self._ping_interval = ping_interval
        self._silence_timeout = silence_timeout
        self._on_disconnect = on_disconnect

    async def run(self) -> None:
        """Runs until cancelled. Publishing errors are not retried and propagate."""
        # publishing stays outside the reconnect loop: a Kafka error is not a reason
        # to drop the exchange connection
        async with aclosing(self._messages()) as messages:
            async for raw in messages:
                for item in self._parser.parse(raw, datetime.now(UTC)):
                    await self._publish(item)

    async def _messages(self) -> AsyncGenerator[str]:
        attempt = 0
        while True:
            try:
                async with self._connect() as socket:
                    self._parser.reset()
                    for request in self._subscriptions:
                        await socket.send(request)
                    log.info("connected", exchange=self._exchange)
                    pinger = asyncio.create_task(self._ping(socket))
                    try:
                        while True:
                            raw = await asyncio.wait_for(socket.recv(), self._silence_timeout)
                            attempt = 0
                            yield raw
                    finally:
                        pinger.cancel()
                        await asyncio.gather(pinger, return_exceptions=True)
            except _CONNECTION_ERRORS as error:
                self._on_disconnect()
                delay = self._delay(attempt)
                log.warning(
                    "connection lost",
                    exchange=self._exchange,
                    error=repr(error),
                    retry_in=round(delay, 2),
                )
                attempt += 1
                await asyncio.sleep(delay)

    async def _ping(self, socket: Socket) -> None:
        if self._ping_message is None:
            return
        # a broken connection is noticed and handled by the reading side
        with suppress(*_CONNECTION_ERRORS):
            while True:
                await asyncio.sleep(self._ping_interval)
                await socket.send(self._ping_message)


class BybitIngestor(StreamIngestor):
    def __init__(
        self,
        *,
        symbols: Sequence[str],
        connect: Connect,
        publish: Publish,
        parser: bybit.BybitParser | None = None,
        delay: Callable[[int], float] = backoff_delay,
        ping_interval: float = 20.0,
        silence_timeout: float = 45.0,
        on_disconnect: Callable[[], None] = _ignore,
    ) -> None:
        super().__init__(
            exchange="bybit",
            parser=parser or bybit.BybitParser(),
            # bybit rejects a whole request over one unknown topic, so a mistyped
            # symbol must not share a request with the others
            subscriptions=[bybit.subscribe_message([symbol]) for symbol in symbols],
            connect=connect,
            publish=publish,
            delay=delay,
            ping=json.dumps({"op": "ping"}),
            ping_interval=ping_interval,
            silence_timeout=silence_timeout,
            on_disconnect=on_disconnect,
        )


class BinanceIngestor(StreamIngestor):
    def __init__(
        self,
        *,
        symbols: Sequence[str],
        parser: binance.BinanceParser,
        connect: Connect,
        publish: Publish,
        delay: Callable[[int], float] = backoff_delay,
        silence_timeout: float = 45.0,
        on_disconnect: Callable[[], None] = _ignore,
    ) -> None:
        # no application ping: binance pings and the websocket library answers
        super().__init__(
            exchange="binance",
            parser=parser,
            subscriptions=[binance.subscribe_message(symbols)],
            connect=connect,
            publish=publish,
            delay=delay,
            silence_timeout=silence_timeout,
            on_disconnect=on_disconnect,
        )
