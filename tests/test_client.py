import asyncio
import json
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager, suppress
from typing import Any

import pytest
from websockets.exceptions import ConnectionClosedError

from perp_radar.events import Ticker, Trade
from perp_radar.ingestor.client import BybitIngestor
from tests.conftest import delta_message, ticker_fields, ticker_message, trade_message

PONG = '{"success": true, "ret_msg": "pong", "op": "ping"}'


class FakeSocket:
    """Replays a script. Exceptions in it are raised, then the socket goes silent."""

    def __init__(self, *script: str | Exception) -> None:
        self.script = list(script)
        self.sent: list[dict[str, Any]] = []
        self.closed = False

    async def send(self, message: str) -> None:
        self.sent.append(json.loads(message))

    async def recv(self) -> str:
        if not self.script:
            await asyncio.Event().wait()
        item = self.script.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    def ops(self, name: str) -> list[dict[str, Any]]:
        return [m for m in self.sent if m["op"] == name]


class Harness:
    def __init__(self, *connections: FakeSocket | Exception) -> None:
        self.connections = list(connections)
        self.published: list[Any] = []
        self.attempts: list[int] = []
        self.connects = 0

    @asynccontextmanager
    async def connect(self) -> AsyncIterator[FakeSocket]:
        self.connects += 1
        # once the script runs out the next connection just stays quiet
        item = self.connections.pop(0) if self.connections else FakeSocket()
        if isinstance(item, Exception):
            raise item
        try:
            yield item
        finally:
            item.closed = True

    async def publish(self, item: Any) -> None:
        self.published.append(item)

    def delay(self, attempt: int) -> float:
        self.attempts.append(attempt)
        return 0.0

    def ingestor(self, **overrides: Any) -> BybitIngestor:
        options: dict[str, Any] = {
            "symbols": ["BTCUSDT"],
            "connect": self.connect,
            "publish": self.publish,
            "delay": self.delay,
            "ping_interval": 10.0,
            "silence_timeout": 10.0,
        }
        return BybitIngestor(**options | overrides)


async def run_until(ingestor: BybitIngestor, done: Callable[[], bool]) -> None:
    task = asyncio.create_task(ingestor.run())
    try:
        async with asyncio.timeout(2):
            while not done():
                if task.done():
                    task.result()
                    raise AssertionError("ingestor stopped on its own")
                await asyncio.sleep(0.001)
    finally:
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task


def dropped() -> ConnectionClosedError:
    return ConnectionClosedError(None, None)


async def test_subscribes_and_publishes_events() -> None:
    socket = FakeSocket(trade_message())
    harness = Harness(socket)

    await run_until(harness.ingestor(), lambda: len(harness.published) == 1)

    assert socket.ops("subscribe")[0]["args"]
    assert isinstance(harness.published[0], Trade)
    assert socket.closed


@pytest.mark.parametrize("failure", [dropped(), OSError("network is unreachable")])
async def test_reconnects_and_resubscribes_after_a_drop(failure: Exception) -> None:
    first, second = FakeSocket(failure), FakeSocket(trade_message())
    harness = Harness(first, second)

    await run_until(harness.ingestor(), lambda: len(harness.published) == 1)

    assert first.closed
    assert second.ops("subscribe")


@pytest.mark.parametrize("failure", [OSError("refused"), TimeoutError()])
async def test_delay_grows_while_connecting_keeps_failing(failure: Exception) -> None:
    harness = Harness(failure, failure, failure, FakeSocket(trade_message()))

    await run_until(harness.ingestor(), lambda: len(harness.published) == 1)

    assert harness.attempts == [0, 1, 2]


async def test_delay_starts_over_after_data_arrives() -> None:
    harness = Harness(
        OSError("refused"),
        OSError("refused"),
        FakeSocket(trade_message(), dropped()),
        FakeSocket(trade_message()),
    )

    await run_until(harness.ingestor(), lambda: len(harness.published) == 2)

    assert harness.attempts == [0, 1, 0]


async def test_silent_connection_is_replaced() -> None:
    silent, healthy = FakeSocket(), FakeSocket(trade_message())
    harness = Harness(silent, healthy)

    await run_until(harness.ingestor(silence_timeout=0.05), lambda: len(harness.published) >= 1)

    assert silent.closed


async def test_pongs_keep_a_quiet_connection_alive() -> None:
    class Chatty(FakeSocket):
        replies = 0

        async def recv(self) -> str:
            await asyncio.sleep(0.01)
            self.replies += 1
            return PONG

    socket = Chatty()
    harness = Harness(socket)

    await run_until(harness.ingestor(silence_timeout=0.1), lambda: socket.replies >= 20)

    assert harness.connects == 1
    assert harness.published == []


async def test_sends_pings_on_every_connection() -> None:
    first, second = FakeSocket(), FakeSocket()
    harness = Harness(first, second)

    await run_until(
        harness.ingestor(ping_interval=0.01, silence_timeout=0.1),
        lambda: len(second.ops("ping")) >= 2,
    )

    assert len(first.ops("ping")) >= 2


async def test_ticker_state_does_not_survive_a_reconnect() -> None:
    first = FakeSocket(ticker_message(ticker_fields()), dropped())
    second = FakeSocket(delta_message(markPrice="96600.00"), trade_message())
    harness = Harness(first, second)

    await run_until(harness.ingestor(), lambda: len(harness.published) == 2)

    assert [type(item) for item in harness.published] == [Ticker, Trade]


async def test_publish_failure_stops_the_ingestor() -> None:
    harness = Harness(FakeSocket(trade_message()))

    async def broken_publish(item: Any) -> None:
        raise RuntimeError("kafka is down")

    async with asyncio.timeout(2):
        with pytest.raises(RuntimeError, match="kafka is down"):
            await harness.ingestor(publish=broken_publish).run()
    assert harness.connects == 1


class BybitLikeSocket(FakeSocket):
    """Rejects a whole subscribe request if any topic in it is unknown, as bybit does."""

    def __init__(self) -> None:
        super().__init__()
        self.inbox: asyncio.Queue[str] = asyncio.Queue()

    async def send(self, message: str) -> None:
        await super().send(message)
        request = self.sent[-1]
        if request["op"] != "subscribe":
            return
        rejected = any(topic.endswith(".NOSUCHUSDT") for topic in request["args"])
        reply = {"success": not rejected, "ret_msg": "", "op": "subscribe"}
        self.inbox.put_nowait(json.dumps(reply))
        if "publicTrade.BTCUSDT" in request["args"] and not rejected:
            self.inbox.put_nowait(trade_message())

    async def recv(self) -> str:
        return await self.inbox.get()


async def test_unknown_symbol_does_not_block_the_others() -> None:
    harness = Harness(BybitLikeSocket())

    await run_until(
        harness.ingestor(symbols=["NOSUCHUSDT", "BTCUSDT"]),
        lambda: len(harness.published) == 1,
    )

    assert isinstance(harness.published[0], Trade)


async def test_every_symbol_is_subscribed_separately_on_every_connection() -> None:
    first, second = FakeSocket(dropped()), FakeSocket(trade_message())
    harness = Harness(first, second)

    await run_until(
        harness.ingestor(symbols=["BTCUSDT", "ETHUSDT"]),
        lambda: len(harness.published) == 1,
    )

    for socket in (first, second):
        requested = [{t.split(".")[1] for t in m["args"]} for m in socket.ops("subscribe")]
        assert requested == [{"BTCUSDT"}, {"ETHUSDT"}]
