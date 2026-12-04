"""The real websocket client against a server on this machine."""

from collections.abc import AsyncIterator

import pytest
from websockets.asyncio.server import ServerConnection, serve

from perp_radar.ingestor.client import websocket_connector


async def echo_then_binary(connection: ServerConnection) -> None:
    await connection.send(await connection.recv())
    await connection.send(b'{"op": "pong"}')
    await connection.wait_closed()


@pytest.fixture
async def url() -> AsyncIterator[str]:
    async with serve(echo_then_binary, "127.0.0.1", 0) as server:
        port = next(iter(server.sockets)).getsockname()[1]
        yield f"ws://127.0.0.1:{port}"


async def test_messages_go_both_ways_as_text(url: str) -> None:
    async with websocket_connector(url)() as socket:
        await socket.send("hello")

        assert await socket.recv() == "hello"
        # a binary frame must reach the parser as a string too
        assert await socket.recv() == '{"op": "pong"}'


async def test_refused_connection_is_an_os_error() -> None:
    with pytest.raises(OSError):
        async with websocket_connector("ws://127.0.0.1:1")():
            pass
