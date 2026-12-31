"""Drops reads of several idle channels share a request and keep each channel's failure to itself."""

import asyncio
from types import SimpleNamespace
from unittest.mock import MagicMock

import aiohttp
import pytest

from src.api.gql_client import _private_discovery
from src.exceptions import ExitRequest, GQLException, MinerException
from src.models.channel import Channel
from src.services import idle_watch
from src.services.idle_watch import IdleWatchService


def _service(reply):
    sent = []

    async def request(ops):
        assert _private_discovery.get()  # which campaigns an account sees stays out of the log
        sent.append(ops)
        result = reply(ops)
        return await result if asyncio.iscoroutine(result) else result

    twitch = SimpleNamespace(gql_request=request, gui=MagicMock())
    service = object.__new__(IdleWatchService)
    service._twitch = twitch
    return service, [Channel(twitch, id=n, login=f"c{n}") for n in range(1, 43)], sent


def _answer(op):
    number = op["variables"]["channelID"]
    return {"data": {"channel": {"viewerDropCampaigns": None if number == "3" else [{"id": number}]}}}


def _campaigns(number):
    return [] if number == 3 else [{"id": str(number)}]


@pytest.mark.asyncio
async def test_twenty_channels_share_a_request_with_the_same_operation_as_a_single_read():
    service, channels, sent = _service(lambda ops: [_answer(op) for op in ops])
    assert await service._fetch_drop_campaigns(channels) == [_campaigns(c.id) for c in channels]
    assert sorted(len(ops) for ops in sent) == [2, 20, 20]

    _, (channel, *_rest), alone = _service(_answer)
    with idle_watch.private_gql_discovery():
        assert await channel.fetch_drop_campaigns() == _campaigns(1)
    assert alone == [sent[0][0]]


@pytest.mark.asyncio
async def test_one_channel_is_read_on_its_own():
    service, channels, sent = _service(_answer)
    assert await service._fetch_drop_campaigns(channels[:1]) == [_campaigns(1)]
    assert len(sent) == 1 and not isinstance(sent[0], list)
    assert await service._fetch_drop_campaigns([]) == []


@pytest.mark.asyncio
@pytest.mark.parametrize("bad", [{"data": {"channel": None}}, {"errors": [{"message": "server error"}], "data": {}}])
async def test_an_unreliable_answer_fails_only_its_channel_without_another_request(bad):
    service, channels, sent = _service(lambda ops: [bad if n == 1 else _answer(op) for n, op in enumerate(ops)])
    results = await service._fetch_drop_campaigns(channels[:20])
    assert isinstance(results[1], (MinerException, TypeError))
    assert [r for n, r in enumerate(results) if n != 1] == [_campaigns(c.id) for c in channels[:20] if c.id != 2]
    assert len(sent) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [GQLException("bad"), aiohttp.ClientError(), "stall"])
async def test_a_refused_batch_is_read_per_channel(monkeypatch, failure):
    monkeypatch.setattr(idle_watch, "STREAM_CHECK_TIMEOUT", 0.2)
    monkeypatch.setattr(idle_watch, "DROPS_READ_TIMEOUT", 0.2)

    def reply(ops):
        if isinstance(ops, list) or ops["variables"]["channelID"] == "2":
            if failure == "stall":
                return asyncio.sleep(9)
            raise failure
        return _answer(ops)

    service, channels, sent = _service(reply)
    started = asyncio.get_running_loop().time()
    results = await service._fetch_drop_campaigns(channels[:20])
    assert asyncio.get_running_loop().time() - started < 1  # the batch and the single reads each have a limit
    assert isinstance(results[1], TimeoutError if failure == "stall" else type(failure))
    assert [r for n, r in enumerate(results) if n != 1] == [_campaigns(c.id) for c in channels[:20] if c.id != 2]
    assert len(sent) == 21


@pytest.mark.asyncio
async def test_a_closing_miner_asks_nothing_more():
    def reply(_ops):
        raise ExitRequest

    service, channels, sent = _service(reply)
    results = await service._fetch_drop_campaigns(channels[:20])
    assert len(results) == 20 and all(isinstance(result, ExitRequest) for result in results)
    assert len(sent) == 1
