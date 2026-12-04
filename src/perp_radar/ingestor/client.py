import asyncio
import json
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Sequence
from contextlib import AbstractAsyncContextManager, aclosing, asynccontextmanager, suppress
from datetime import UTC, datetime
from typing import Protocol

import structlog
from websockets.asyncio.client import connect as ws_connect
from websockets.exceptions import WebSocketException

from perp_radar.ingestor.backoff import backoff_delay
from perp_radar.ingestor.bybit import BybitParser, Parsed, subscribe_message

log = structlog.get_logger()

# TimeoutError is an OSError, so silence and handshake timeouts are covered too
_CONNECTION_ERRORS = (OSError, WebSocketException)


class Socket(Protocol):
    async def send(self, message: str) -> None: ...

    async def recv(self) -> str: ...


Connect = Callable[[], AbstractAsyncContextManager[Socket]]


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


class BybitIngestor:
    def __init__(
        self,
        *,
        symbols: Sequence[str],
        connect: Connect,
        publish: Callable[[Parsed], Awaitable[None]],
        delay: Callable[[int], float] = backoff_delay,
        ping_interval: float = 20.0,
        silence_timeout: float = 45.0,
    ) -> None:
        self._symbols = list(symbols)
        self._connect = connect
        self._publish = publish
        self._delay = delay
        self._ping_interval = ping_interval
        self._silence_timeout = silence_timeout
        self._parser = BybitParser()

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
                    # bybit rejects a whole request over one unknown topic, so a mistyped
                    # symbol must not share a request with the others
                    for symbol in self._symbols:
                        await socket.send(subscribe_message([symbol]))
                    log.info("connected to bybit", symbols=self._symbols)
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
                delay = self._delay(attempt)
                log.warning("bybit connection lost", error=repr(error), retry_in=round(delay, 2))
                attempt += 1
                await asyncio.sleep(delay)

    async def _ping(self, socket: Socket) -> None:
        # a broken connection is noticed and handled by the reading side
        with suppress(*_CONNECTION_ERRORS):
            while True:
                await asyncio.sleep(self._ping_interval)
                await socket.send(json.dumps({"op": "ping"}))
