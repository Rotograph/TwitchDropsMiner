"""Watch requests share a connection when the server allows it."""

import asyncio
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from aiohttp import HttpVersion11
from multidict import CIMultiDict

from src.api.http_client import HTTPClient, _KeepAliveHandler
from src.config import ClientType, State
from src.models.channel import Channel


KEEP = b"HTTP/1.1 200 OK\r\nConnection: keep-alive\r\n"


@asynccontextmanager
async def _client(reply: bytes, *, close: bool = False):
    """An HTTPClient, the URL of a raw server that answers `reply`, and its connection count."""
    connections, requests = [], []

    async def serve(reader, writer):
        connections.append(writer)
        try:
            while head := await reader.readuntil(b"\r\n\r\n"):
                requests.append(head.decode())
                writer.write(reply)
                await writer.drain()
                if close:
                    break
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            writer.close()

    server = await asyncio.start_server(serve, "127.0.0.1", 0)
    http = HTTPClient(SimpleNamespace(proxy="", connection_quality=1), MagicMock(),
                      SimpleNamespace(_state=State.IDLE), ClientType.WEB)
    http._browser_mode = True  # leaves the cookie file alone
    try:
        yield http, f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/segment.ts", connections, requests
    finally:
        await http.close()
        server.close()


async def _send(http, method: str, url: str, count: int = 3) -> list[tuple[int, bytes]]:
    answers = []
    for _ in range(count):
        async with http.request(method, url) as response:
            answers.append((response.status, await response.read()))
        await asyncio.sleep(0.01)
    return answers


@pytest.mark.asyncio
@pytest.mark.parametrize(("reply", "connections"), [
    (KEEP + b"\r\n", 1),  # what Twitch's CDN sends
    (KEEP + b"Content-Length: 73884\r\n\r\n", 1),
    (b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n", 3),
    (KEEP + b"Connection: close\r\n\r\n", 3),
    (b"HTTP/1.0 200 OK\r\n\r\n", 3),
])
async def test_segment_checks_reuse_the_connection_unless_the_server_closes_it(reply, connections):
    async with _client(reply) as (http, url, opened, requests):
        assert await _send(http, "HEAD", url) == [(200, b"")] * 3
        assert len(requests) == 3
        assert len(opened) == connections


@pytest.mark.asyncio
async def test_a_server_that_drops_the_connection_costs_no_request():
    async with _client(KEEP + b"\r\n", close=True) as (http, url, opened, requests):
        assert await _send(http, "HEAD", url) == [(200, b"")] * 3
        assert len(requests) == len(opened) == 3
        http.gui.print.assert_not_called()


@pytest.mark.asyncio
async def test_a_body_without_a_length_still_ends_with_its_connection():
    async with _client(KEEP + b"\r\nbody", close=True) as (http, url, opened, _requests):
        assert await _send(http, "GET", url, 2) == [(200, b"body")] * 2
        assert len(opened) == 2


@pytest.mark.asyncio
async def test_playlist_polls_reuse_the_connection():
    async with _client(KEEP + b"Content-Length: 7\r\n\r\n#EXTM3U") as (http, url, opened, requests):
        channel = SimpleNamespace(_twitch=http)
        for _ in range(3):
            assert await Channel._watch_response(channel, "GET", url) == (200, "#EXTM3U")
        assert len(requests) == 3
        assert not any("connection: close" in request.lower() for request in requests)
        assert len(opened) == 1


@pytest.mark.asyncio
async def test_a_renamed_private_part_of_aiohttp_only_costs_the_reuse():
    handler = _KeepAliveHandler(asyncio.get_running_loop())
    vars(handler).pop("_skip_payload", None)
    message = SimpleNamespace(version=HttpVersion11, headers=CIMultiDict(Connection="keep-alive"), should_close=True)
    closes = handler._should_close
    handler.feed_data((message, MagicMock()), 0)
    assert handler._should_close is closes
    assert handler._buffer
