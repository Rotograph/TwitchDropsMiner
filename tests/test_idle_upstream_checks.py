"""Points, bets and idle channels together with the upstream request and discovery checks."""
import asyncio
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from src.api.gql_client import GQLClient
from src.config import ClientType
from src.exceptions import MinerException, RequestInvalid
from src.models.channel import Channel
from tests.test_points_events import BET_OK, event, logged, settle, setup


SHIPPED = {
    "prediction_strategy": "smart", "prediction_percent": 5, "prediction_max_points": 1000,
    "prediction_max_pool_percent": 10, "prediction_min_balance": 0, "prediction_min_voters": 0, "prediction_min_odds": 1.0,
}
STRICT = SHIPPED | {"prediction_min_odds": 2.0, "prediction_max_points": 1500, "watch_slots": 2}


def queue(tw, reply, meanwhile):
    out = []

    async def request(op):
        await meanwhile()
        out.append(op.dispatch_allowed())
        if not out[-1]:
            raise RequestInvalid()
        return reply

    tw.gql_request = AsyncMock(side_effect=request)
    return out


def client(tw, before=lambda: None):
    bodies = []

    class Http:
        @asynccontextmanager
        async def request(self, method, url, *, json, check_dispatch=None, **kw):
            before()
            check_dispatch()
            bodies.append(json["variables"]["input"])
            yield SimpleNamespace(status=200, json=AsyncMock(return_value=BET_OK))

    auth = SimpleNamespace(browser_active=False, headers=lambda **_: {})
    auth.validate = AsyncMock(return_value=auth)
    tw.gql_request = GQLClient(Http(), auth, ClientType.ANDROID_APP).request
    return bodies


@pytest.mark.asyncio
@pytest.mark.parametrize("options, slots", [(SHIPPED, 1), (STRICT, 1), (STRICT, 2)])
async def test_normal_bet_goes_out(options, slots):
    svc, tw, a, _ = setup(**options)
    svc.balances[1] = 100_000
    if slots == 2:
        svc.mode, svc.side_channel, tw._watching = "side", a, None
        tw._campaigns, tw.wanted_games = {}, []
        svc._side_drops[a.broadcast_id] = ((), 0.0, ())
    bodies = client(tw)
    # 55/45 users, the smaller pool pays over 2
    await svc.events.predictions.process_event(1, event(pairs=((55, 90_000), (45, 60_000))))
    await asyncio.sleep(0.02)
    await svc.events.predictions.process_event(1, event(pairs=((55, 90_000), (45, 60_000))))
    await asyncio.sleep(0.02)
    second = event()["data"]["event"]["outcomes"][1]["id"]
    assert [(b["outcomeID"], b["points"]) for b in bodies] == [(second, options["prediction_max_points"])]


@pytest.mark.asyncio
@pytest.mark.parametrize("gain", [0, 10, 50, 1000])
async def test_points_earned_while_a_bet_waits_do_not_withdraw_it(gain):
    """Odds of the bet that is sent are still exactly the minimum: more balance is no reason to refuse it."""
    svc, tw, *_ = setup(**(STRICT | {"prediction_strategy": "high_odds"}))
    svc.balances[1] = 1000  # stake 50

    async def earns():
        svc.balances[1] += gain

    out = queue(tw, BET_OK, earns)
    await svc.events.predictions.process_event(1, event(pairs=((10, 1050), (10, 1000))))
    await settle()
    assert out == [True], "withdrawn after the balance rose"
    assert logged(tw) == ["bet_placed"]


@pytest.mark.asyncio
async def test_a_bonus_claim_withdrawn_by_a_short_pause_is_tried_again():
    svc, tw, a, _ = setup(claim_channel_points=True)
    tw.idle_channels_changed = MagicMock()

    async def pause_resume():
        svc.set_points_paused(True)
        svc.set_points_paused(False)

    ok = {"data": {"claimCommunityPoints": {"claim": {"id": "c1"}, "error": None}}}
    out = queue(tw, ok, pause_resume)
    await svc.claim(a, "c1")
    # sent, or marked so that the next tick reads the open bonus again
    assert out == [True] or svc._claim_failed


@pytest.mark.asyncio
@pytest.mark.parametrize("title, viewers", [("t", 5), (None, 5), ("t", None)])
async def test_idle_channel_stream_check(title, viewers, monkeypatch):
    tw = MagicMock()
    tw.settings.idle_channels = ["aa"]
    ch = Channel(tw, id=1, login="aa", verify_drops=True)
    monkeypatch.setattr(Channel, "fetch_drop_campaigns", AsyncMock(return_value=[]))
    tw.gql_request = AsyncMock(return_value={"data": {"user": {
        "id": "1", "displayName": "AA", "broadcastSettings": {"title": title, "game": None},
        "stream": {"id": "77", "viewersCount": viewers}}}})
    await ch.update_stream()
    assert ch.online and ch.broadcast_id == 77


@pytest.mark.asyncio
@pytest.mark.parametrize("reply_id", ["2", None])
async def test_idle_channel_refuses_the_stream_of_another_channel(reply_id):
    tw = MagicMock()
    tw.settings.idle_channels = ["aa"]
    ch = Channel(tw, id=1, login="aa", verify_drops=True)
    tw.gql_request = AsyncMock(return_value={"data": {"user": {
        "id": reply_id, "displayName": "BB", "broadcastSettings": {"title": "t", "game": None},
        "stream": {"id": "77", "viewersCount": 5}}}})
    with pytest.raises(MinerException, match="discovery"):
        await ch.get_stream()


@pytest.mark.asyncio
async def test_reconnect_resubscribes_every_topic_and_a_flood_of_events_starves_nothing():
    from src.config import WebsocketTopic
    from tests.test_websocket_wait import connected
    got = []

    async def process(_t, m):
        got.append(m["n"])

    drops = [WebsocketTopic("Channel", "StreamState", n, process) for n in range(1, 26)]
    events = [WebsocketTopic("Channel", "Predictions", n, AsyncMock()) for n in range(1, 21)]
    for e in events:
        e.optional = True
    async with connected() as (socket, pubsub):
        socket.add_topics({*drops, *events})
        want = {str(t) for t in (*drops, *events)}

        def names(c):
            return {t for _, m in pubsub.sent("LISTEN", c) for t in m["data"]["topics"]}

        await pubsub.until(lambda: names(1) == want)
        for n in range(300):
            await pubsub.publish(events[n % 20], {})
            if n % 30 == 0:
                await pubsub.publish(drops[0], {"n": n})
        late = WebsocketTopic("Channel", "StreamState", 99, process)
        socket.add_topics({late})
        await pubsub.until(lambda: str(late) in names(1))
        await asyncio.sleep(0.7)
        assert got == list(range(0, 300, 30))
        await pubsub.connections[-1].send_json({"type": "RECONNECT"})
        await pubsub.until(lambda: names(2) == want | {str(late)}, 5)
