"""Directory lookups of several games share a request and keep each game's failure to itself."""

import asyncio
from types import SimpleNamespace

import aiohttp
import pytest

from src.core import client as client_module
from src.core.client import Twitch
from src.exceptions import ExitRequest, GQLException
from src.models.game import Game
from src.services.channel_service import ChannelService


GAMES = [Game({"id": str(n), "name": f"Game {n}"}) for n in range(1, 43)]


def _answer(operation):
    number = operation["variables"]["slug"].rsplit("-", 1)[1]
    return {"data": {"game": None if number == "3" else {"streams": {"edges": [
        {"node": {"id": f"9{number}", "broadcaster": {"id": number, "login": f"c{number}", "displayName": f"C{number}"},
                  "game": {"id": number, "name": f"Game {number}"}, "viewersCount": 1, "title": "Live"}},
        {"node": {"id": "8", "broadcaster": None}},
    ]}}}}


def _client(reply):
    client = object.__new__(Twitch)
    sent = []

    async def request(ops):
        sent.append(ops)
        result = reply(ops)
        return await result if asyncio.iscoroutine(result) else result

    client.gql_request = request
    client.gui = SimpleNamespace(channels=SimpleNamespace())
    client._channel_service = ChannelService(client)
    return client, sent


def _expected(missing=()):
    return [(game, [] if game.id in (3, *missing) else [game.id]) for game in GAMES]


def _found(result):
    return [(game, [channel.id for channel in channels]) for game, channels in result]


@pytest.mark.asyncio
async def test_twenty_games_share_a_request_with_the_same_variables_as_a_single_lookup():
    client, sent = _client(lambda ops: [_answer(op) for op in ops])
    result = await client._discover_drops_channels(GAMES)
    assert _found(result) == _expected()
    assert [len(ops) for ops in sent] == [20, 20, 2]
    assert all(channel.drops_enabled for _game, channels in result for channel in channels)

    single, alone = _client(_answer)
    await single.get_live_streams(GAMES[0], drops_enabled=True)
    assert alone == [sent[0][0]]


@pytest.mark.asyncio
async def test_one_game_is_asked_on_its_own():
    client, sent = _client(_answer)
    assert _found(await client._discover_drops_channels(GAMES[:1])) == _expected()[:1]
    assert len(sent) == 1 and not isinstance(sent[0], list)
    assert await client._discover_drops_channels([]) == []


@pytest.mark.asyncio
@pytest.mark.parametrize("bad", [{"data": None}, {}, {"data": {"game": {}}}, {"data": {"game": {"streams": None}}},
                                 {"data": {"game": {"streams": {"edges": [{"node": None}]}}}}])
async def test_an_unusable_answer_loses_only_its_game_without_another_request(caplog, bad):
    client, sent = _client(lambda ops: [bad if op["variables"]["slug"] == "game-2" else _answer(op) for op in ops])
    assert _found(await client._discover_drops_channels(GAMES)) == _expected(missing=(2,))
    assert len(sent) == 3
    assert [message for message in caplog.messages if "is unavailable" in message and "Game 2" in message]


@pytest.mark.asyncio
@pytest.mark.parametrize("answers", [19, 21])
async def test_a_batch_with_a_missing_answer_is_asked_per_game(answers):
    client, sent = _client(lambda ops: [_answer(ops[0])] * answers if isinstance(ops, list) else _answer(ops))
    assert _found(await client._discover_drops_channels(GAMES[:20])) == _expected()[:20]
    assert len(sent) == 21


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [GQLException("bad"), aiohttp.ClientError(), "stall"])
async def test_a_game_that_fails_loses_only_its_own_channels(monkeypatch, caplog, failure):
    monkeypatch.setattr(client_module, "STREAM_CHECK_TIMEOUT", 0.05)

    def reply(ops):
        if isinstance(ops, list):
            if ops[0]["variables"]["slug"] != "game-1":
                return [_answer(op) for op in ops]
            if failure == "stall":  # a request that keeps failing is retried without end
                return asyncio.Event().wait()
            raise failure
        if ops["variables"]["slug"] == "game-2":
            raise GQLException("bad") if failure == "stall" else failure
        return _answer(ops)

    client, sent = _client(reply)
    async with asyncio.timeout(1):
        found = await client._discover_drops_channels(GAMES)
    assert _found(found) == _expected(missing=(2,))
    assert len(sent) == 3 + 20
    assert any("Game 2" in message for message in caplog.messages)


@pytest.mark.asyncio
async def test_a_closing_miner_stops_the_lookup():
    def reply(_ops):
        raise ExitRequest

    client, sent = _client(reply)
    with pytest.raises(ExitRequest):
        await client._discover_drops_channels(GAMES)
    assert len(sent) == 1
