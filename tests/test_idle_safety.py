"""Idle watching requests that wait for their turn, its chat, and its topics next to the drop topics."""

import asyncio
import json
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import aiohttp
import pytest

from src.api.gql_client import _private_discovery
from src.config import GQLRawQuery, WebsocketTopic
from src.exceptions import RequestInvalid
from src.websocket.websocket import Websocket
from tests.test_points_events import (
    BET_OK,
    FakeChat,
    chat_setup,
    event,
    logged,
    raid,
    sent,
    settle,
    setup,
)
from tests.test_session_lifecycle import miner
from tests.test_watch_slots import OTHER, listing, mined_campaign
from tests.test_websocket_wait import connected


def queue(tw, reply, meanwhile):
    """Let meanwhile() happen while the request waits; the list tells whether it was sent."""
    dispatched = []

    async def request(op):
        await meanwhile()
        dispatched.append(op.dispatch_allowed())
        if not dispatched[-1]:
            raise RequestInvalid()
        return reply

    tw.gql_request = AsyncMock(side_effect=request)
    return dispatched


@pytest.mark.asyncio
@pytest.mark.parametrize("end, joins", [("raid_go_v2", False), ("raid_cancel_v2", False), ("raid_update_v2", True)])
async def test_a_raid_that_ends_while_its_join_waits_is_not_joined(end, joins):
    svc, tw, *_ = setup()

    async def ends():
        await svc.events.process_raid(1, {**raid(), "type": end})

    dispatched = queue(tw, {"data": {"joinRaid": {"raid": {"id": "r1"}}}}, ends)
    await svc.events.process_raid(1, raid())
    assert dispatched == [joins]
    assert logged(tw) == (["raid_joined"] if joins else [])
    await svc.events.process_raid(1, raid())  # a late countdown message
    assert len(sent(tw)) == 1


@pytest.mark.parametrize("pause", ["mining", "points"])
def test_a_pause_withdraws_waiting_requests_even_when_resumed_at_once(tmp_path, monkeypatch, pause):
    client = miner(tmp_path, monkeypatch)
    client.settings.join_chat = False
    change = client.set_paused if pause == "mining" else client.idle_watch.set_points_paused
    guard = client.idle_watch.dispatch_guard(lambda: True)
    assert guard()
    change(True)
    change(False)
    assert not guard()
    assert client.idle_watch.dispatch_guard(lambda: True)()


@pytest.mark.asyncio
@pytest.mark.parametrize("change, bets", [
    ({"prediction_max_points": 20}, False),
    ({"prediction_percent": 1}, False),
    ({"prediction_min_balance": 5000}, False),
    ({"prediction_strategy": "favourite"}, False),  # the other outcome
    ({"prediction_max_points": 200000}, True),
])
async def test_a_waiting_bet_still_obeys_the_settings_when_its_turn_comes(change, bets):
    svc, tw, *_ = setup(prediction_strategy="most_voted")

    async def save():
        vars(tw.settings).update(change)

    dispatched = queue(tw, BET_OK, save)
    await svc.events.predictions.process_event(1, event())
    await settle()
    assert dispatched == [bets]
    assert logged(tw) == (["bet_placed"] if bets else [])
    assert svc.events.predictions.open_bets is bets


@pytest.mark.asyncio
async def test_chat_turned_off_while_it_connects_sends_no_login():
    class Connecting(FakeChat):
        async def __aenter__(self):
            tw.settings.join_chat = False
            return self

    ws = Connecting([])
    _, tw, a, _, _, chat = chat_setup([ws])
    await chat._run(a)
    assert ws.sent == []


@pytest.mark.asyncio
@pytest.mark.parametrize("proxy, used", [("socks5://127.0.0.1:1080", None), ("http://127.0.0.1:8080",) * 2, ("", None)])
async def test_chat_leaves_a_socks_proxy_to_the_session(proxy, used):
    # aiohttp refuses a SOCKS address as proxy=; the session's connector already uses it
    _, tw, a, _, session, chat = chat_setup([FakeChat([])])
    tw.settings.proxy = proxy
    await chat._session(a)
    assert session.ws_connect.call_args.kwargs["proxy"] == used


@pytest.mark.asyncio
async def test_points_requests_stay_out_of_the_raw_gql_log():
    svc, tw, *_ = setup()
    private = []

    async def request(op):
        private.append(_private_discovery.get())
        return [{}] if isinstance(op, list) else {"data": {}}

    tw.gql_request = request
    await svc.events.process_raid(1, raid())
    await svc.gql(GQLRawQuery("query A { a }", operation_name="A"))
    await svc._lookup(["a"])
    assert private == [True] * 3 and not _private_discovery.get()


@pytest.mark.parametrize("game, free", [(None, True), (OTHER, False)])
def test_a_hand_picked_excluded_game_keeps_its_campaigns_from_the_second_slot(game, free):
    # the pick is mined although its game is not in wanted_games
    svc, tw, a = listing({"c": mined_campaign(OTHER)})
    tw._manual_excluded_game = game
    assert svc.side_candidate(a) is free


@pytest.mark.asyncio
async def test_event_topics_never_share_a_listen_with_drop_topics():
    svc, tw, *_ = setup()
    svc.events.sync()
    events = [topic for ws in tw.websocket.websockets for topic in ws.topics.values()]
    assert len(events) == 6 and all(topic.optional for topic in events)
    drops = [WebsocketTopic("Channel", "StreamState", number, AsyncMock()) for number in (1, 2)]
    async with connected() as (socket, pubsub):
        socket.add_topics({*events, *drops})
        await pubsub.until(lambda: len(pubsub.sent("LISTEN")) == 2)
        batches = [set(message["data"]["topics"]) for _, message in pubsub.sent("LISTEN")]
    assert sorted(batches, key=len) == [set(map(str, drops)), set(map(str, events))]


@pytest.mark.asyncio
async def test_a_corrupt_event_loses_no_drop_message_and_no_payload_reaches_the_log(caplog):
    got = asyncio.Event()

    async def process(_target, message):
        assert message == {"private": "payload"}
        got.set()

    drop = WebsocketTopic("User", "Drops", 42, process)
    points = WebsocketTopic("Channel", "Raid", 1, AsyncMock())
    points.optional = True
    with caplog.at_level(logging.DEBUG, logger="TwitchDrops.websocket"):
        async with connected() as (socket, pubsub):
            socket.add_topics({drop, points})
            await pubsub.until(lambda: len(pubsub.sent("LISTEN")) == 2)
            for bad in ([], {"type": "MESSAGE", "data": None}):
                await pubsub.connections[-1].send_json(bad)
            await pubsub.connections[-1].send_json(
                {"type": "MESSAGE", "data": {"topic": str(points), "message": "{payload"}})
            await pubsub.publish(drop, {"private": "payload"})
            await asyncio.wait_for(got.wait(), 2)
            assert len(pubsub.connections) == 1  # no reconnect either
    points._process.assert_not_called()
    assert "payload" not in caplog.text and "received" in caplog.text


@pytest.mark.asyncio
async def test_an_event_is_handled_at_once_on_a_busy_socket():
    topic = WebsocketTopic("Channel", "Raid", 1, AsyncMock())
    topic.optional = True
    frames = [aiohttp.WSMessage(aiohttp.WSMsgType.TEXT, json.dumps(
        {"type": "MESSAGE", "data": {"topic": name, "message": "{}"}}), "") for name in ("drops", str(topic), "later")]
    socket = SimpleNamespace(
        _twitch=SimpleNamespace(diagnostics=MagicMock()), _idx=0, topics={str(topic): topic},
        _ws=SimpleNamespace(get_with_default=lambda _: SimpleNamespace(receive=AsyncMock(side_effect=frames))),
    )
    messages = []
    await Websocket._gather_recv(socket, messages)
    assert [message["data"]["topic"] for message in messages] == ["drops", str(topic)]
