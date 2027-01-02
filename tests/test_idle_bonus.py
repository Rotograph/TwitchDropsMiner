"""Bonus claims go to a synthetic GraphQL transport. Nothing here contacts Twitch."""

import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio

from src.api.gql_client import GQLClient
from src.api.http_client import HTTPClient
from src.auth.session_bundle import SessionError
from src.config import GQL_OPERATIONS, ClientType, State
from src.config.settings import Settings
from src.core.client import Twitch
from src.exceptions import GQLException
from src.services.idle_ledger import IdleLedger
from src.services.idle_watch import IdleChannel
from src.services.points_bonus import PointsBonus
from src.web import app as web_app
from src.web.app import SettingsUpdate
from src.web.managers.settings import SettingsManager
from tests.javascript_helpers import NODE
from tests.test_idle_watch import Miner, ban_reply, user
from tests.test_imported_session import bundle_data, imported, login, transport
from tests.test_priority_fallback_frontend import PRIORITY_SETUP
from tests.test_telegram_frontend import run_javascript


READ, CLAIM = "ChannelPointsContext", "ClaimCommunityPoints"


def points(claim="sample-claim", channel="1"):
    return {"data": {"community": {"channel": {"id": channel, "self": {"communityPoints": {
        "balance": 50, "availableClaim": claim and {"id": claim},
    }}}}}}


@pytest_asyncio.fixture
async def miner(monkeypatch, tmp_path):
    tw = Miner(monkeypatch, ["one", "two"])
    tw._auth_state = SimpleNamespace(logged_in=True, user_id=42)
    tw._changing_auth = False
    tw.settings.claim_bonus = True
    tw.clock = [1000.0]
    monkeypatch.setattr("src.services.points_bonus.monotonic", lambda: tw.clock[0])
    tw.replies = {READ: points(), CLAIM: {"data": {"claimCommunityPoints": {"error": None}}}}
    tw.calls, tw.allowed = [], []

    async def request(op):
        if isinstance(op, list):
            return await tw.answer(op)
        tw.calls.append((op["operationName"], op["variables"]))
        reply = tw.replies[op["operationName"]]
        if callable(reply):
            reply = await reply(op)
        if isinstance(reply, Exception):
            raise reply
        return reply

    tw.gql_request = AsyncMock(side_effect=request)
    tw.current = IdleChannel(tw, id="1", login="one", display_name="One")
    tw.current.external_update(user(1)["data"]["user"], [])
    tw.idle.channel = tw.current
    tw.bonus = tw.idle._bonus
    tw.bonus.ledger = IdleLedger(tmp_path / "idle-actions.sqlite3")
    yield tw
    await tw.bonus.follow(None)


def names(tw):
    return [name for name, _ in tw.calls]


async def check(tw, channel=None):
    """Report one successful watch and let a due check finish."""
    await tw.bonus.follow(channel or tw.current)
    if tw.bonus._task:
        await asyncio.wait_for(asyncio.wait([tw.bonus._task]), timeout=5)


@pytest.mark.asyncio
async def test_reads_the_idle_channel_every_five_minutes_and_claims_a_bonus_once(miner):
    tw = miner
    for _ in range(3):
        await check(tw)
    assert tw.calls == [
        (READ, {"channelLogin": "one"}),
        (CLAIM, {"input": {"claimID": "sample-claim", "channelID": "1"}}),
    ]
    tw.clock[0] += 299
    await check(tw)
    assert len(tw.calls) == 2
    tw.clock[0] += 1
    await check(tw)
    # Twitch still lists the claimed bonus: read it, but do not claim it again.
    assert names(tw) == [READ, CLAIM, READ]
    tw.replies[READ] = points("next-claim")
    tw.clock[0] += 300
    await check(tw)
    assert names(tw)[3:] == [READ, CLAIM]
    assert not GQL_OPERATIONS[READ].single_attempt and not GQL_OPERATIONS[CLAIM].single_attempt


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", ["ok", "error", "cancelled"])
async def test_slow_dispatch_still_leaves_five_minutes_between_reads(miner, outcome):
    tw = miner
    started = asyncio.Event()

    async def delayed_read(op):
        # Time spent waiting for authentication or the shared browser transport.
        tw.clock[0] += 4
        started.set()
        if outcome == "cancelled":
            await asyncio.Event().wait()
        if outcome == "error":
            raise TimeoutError
        return points(None)

    tw.replies[READ] = delayed_read
    await tw.bonus.follow(tw.current)
    await asyncio.wait_for(started.wait(), timeout=5)
    if outcome == "cancelled":
        await tw.bonus.follow(None)
    else:
        await asyncio.wait_for(tw.bonus._task, timeout=5)
    tw.replies[READ] = points(None)
    tw.clock[0] += 299
    await check(tw)
    assert names(tw) == [READ]
    tw.clock[0] += 1
    await check(tw)
    assert names(tw) == [READ, READ]


@pytest.mark.asyncio
@pytest.mark.parametrize("stage", ["scheduled", "reading", "reserved"])
async def test_new_broadcast_on_same_channel_cannot_inherit_a_bonus_check(miner, stage):
    tw = miner

    def restart_stream():
        tw.current.external_update(user(1, broadcast=11)["data"]["user"], [])

    if stage == "scheduled":
        await tw.bonus.follow(tw.current)
        restart_stream()
        await asyncio.wait_for(tw.bonus._task, timeout=5)
        assert not tw.calls
    elif stage == "reading":
        async def recheck(op):
            # Discovery reuses the channel object while checking for bans.
            tw.rows["one"] = user(1, broadcast=11)
            await tw.idle._live_channels(tw.settings.idle_channels, [tw.current])
            tw.allowed.append(op.dispatch_allowed())
            return points()

        tw.replies[READ] = recheck
        await check(tw)
        assert names(tw) == [READ] and tw.allowed == [False]
        assert not tw.bonus.ledger.path.exists()
    else:
        reserve = tw.bonus.ledger.reserve

        async def restart_after_reservation(*args):
            saved = await reserve(*args)
            restart_stream()
            return saved

        tw.bonus.ledger.reserve = restart_after_reservation
        await check(tw)
        assert tw.bonus.ledger.path.exists() and names(tw) == [READ]
    # Only a successful watch of the new broadcast can start another check.
    tw.clock[0] += 300
    tw.replies[READ] = points("new-bonus")
    await check(tw)
    assert names(tw)[-2:] == [READ, CLAIM]


@pytest.mark.asyncio
async def test_switching_channels_or_reopening_consent_does_not_read_sooner(miner):
    tw = miner
    tw.replies[READ] = points(None)
    await check(tw)
    other = IdleChannel(tw, id="2", login="two", display_name="Two")
    other.external_update(user(2)["data"]["user"], [])
    tw.idle.wake()
    await tw.bonus.follow(None)
    tw.idle._wake.clear()
    tw.idle.channel = other
    await check(tw, other)
    assert names(tw) == [READ]
    tw.clock[0] += 300
    tw.replies[READ] = points(channel="2")
    await check(tw, other)
    assert tw.calls[1:] == [
        (READ, {"channelLogin": "two"}),
        (CLAIM, {"input": {"claimID": "sample-claim", "channelID": "2"}}),
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("reply", [
    TimeoutError("sensitive-details"), GQLException("sensitive-details"),
    {"data": {"claimCommunityPoints": {"error": {"code": "INTERNAL"}}}}, {"data": None}, None,
])
async def test_an_uncertain_claim_is_never_sent_again_even_after_a_restart(miner, caplog, reply):
    tw = miner
    tw.replies[CLAIM] = reply
    await check(tw)
    assert names(tw) == [READ, CLAIM]
    tw.clock[0] += 300
    await check(tw)
    restarted = PointsBonus(tw, tw.idle, IdleLedger(tw.bonus.ledger.path))
    await tw.bonus.follow(None)
    tw.bonus = restarted
    await check(tw)
    assert names(tw) == [READ, CLAIM, READ, READ]
    # Another account may claim a bonus with the same ID.
    tw._auth_state.user_id = 43
    tw.clock[0] += 300
    await check(tw)
    assert names(tw)[4:] == [READ, CLAIM]
    assert "sensitive-details" not in caplog.text and "sample-claim" not in caplog.text


def block(tw, blocker):
    match blocker:
        case "disabled":
            tw.settings.claim_bonus = False
        case "removed":
            tw.settings.idle_channels.clear()
        case "switch":
            tw.idle.channel = IdleChannel(tw, id="2", login="two", display_name="Two")
        case "watch failed":
            tw.idle.channel = None
        case "offline":
            tw.current.external_update(user(1, live=False)["data"]["user"], [])
        case "pause or mining hours":
            tw.mining_time = False
        case "Drops":
            tw.watching_channel.set(object())
        case "ban":
            tw.current.update_ban_status(ban_reply({"isPermanent": True}))
        case "logout":
            tw._auth_state.logged_in = False
        case "auth change":
            tw._changing_auth = True
        case "manual pick":
            tw._manual_target_channel = object()
        case "account":
            tw._auth_state.user_id = 99


BLOCKERS = [
    "disabled", "removed", "switch", "watch failed", "pause or mining hours", "Drops", "ban",
    "logout", "auth change", "manual pick",
]


@pytest.mark.asyncio
@pytest.mark.parametrize("blocker", BLOCKERS)
async def test_no_request_without_consent_and_a_confirmed_idle_watch(miner, blocker):
    block(miner, blocker)
    await check(miner)
    assert miner.calls == [] and not miner.bonus.ledger.path.exists()
    assert miner.bonus._next_check == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("blocker", [*BLOCKERS, "account"])
async def test_a_change_during_the_read_prevents_the_claim(miner, blocker):
    tw = miner

    async def read(op):
        block(tw, blocker)
        # The service catches errors, so a failed assertion in here would go unnoticed.
        tw.allowed.append(op.dispatch_allowed())
        return points()

    tw.replies[READ] = read
    await check(tw)
    assert names(tw) == [READ] and tw.allowed == [False]
    assert not tw.bonus.ledger.path.exists()


@pytest.mark.asyncio
@pytest.mark.parametrize("stop", ["wake", "switch", "Drops"])
@pytest.mark.parametrize("pending", [READ, CLAIM])
async def test_an_inflight_request_is_drained_when_watching_stops(miner, pending, stop):
    tw = miner
    entered, ended = asyncio.Event(), asyncio.Event()

    async def hang(op):
        entered.set()
        try:
            await asyncio.Event().wait()
        finally:
            ended.set()

    answer, tw.replies[pending] = tw.replies[pending], hang
    other = IdleChannel(tw, id="2", login="two", display_name="Two")
    await tw.bonus.follow(tw.current)
    await asyncio.wait_for(entered.wait(), timeout=5)
    await tw.bonus.follow(tw.current)
    assert not ended.is_set()
    if stop == "wake":
        tw.idle.wake()
        await asyncio.wait_for(ended.wait(), timeout=5)
        tw.idle._wake.clear()
        tw.idle.channel = tw.current
    await tw.bonus.follow(other if stop == "switch" else None)
    assert ended.is_set() and tw.bonus._task is None
    tw.replies[pending] = answer
    tw.clock[0] += 300
    await check(tw)
    # A claim that was already sent stays used. An interrupted read leaves the bonus available.
    assert names(tw) == ([READ, READ, CLAIM] if pending == READ else [READ, CLAIM, READ])


@pytest.mark.asyncio
async def test_account_change_before_the_check_starts_sends_nothing(miner):
    await miner.bonus.follow(miner.current)
    miner._auth_state.user_id = 99
    await asyncio.wait([miner.bonus._task], timeout=5)
    assert miner.calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize("pending", [READ, CLAIM])
async def test_a_hanging_request_gives_up_and_is_not_repeated_early(miner, monkeypatch, pending):
    monkeypatch.setattr(PointsBonus, "TIMEOUT", 0.01)

    async def hang(op):
        await asyncio.Event().wait()

    miner.replies[pending] = hang
    await miner.bonus.follow(miner.current)
    done, _ = await asyncio.wait([miner.bonus._task], timeout=5)
    assert done and names(miner)[-1] == pending
    sent = len(miner.calls)
    await check(miner)
    assert len(miner.calls) == sent


@pytest.mark.asyncio
async def test_pause_then_resume_cannot_revalidate_a_pending_claim(miner):
    tw = miner
    tw._manual_excluded_game = None
    tw.manual_channels = MagicMock()
    tw._paused = False
    tw._pause_revision = 0
    tw._resume_at = tw._pause_deadline = None
    tw._schedule_changed = asyncio.Event()
    tw.pause_info = MagicMock()
    tw.is_mining_time = lambda: Twitch.is_mining_time(tw)

    async def read(op):
        tw.allowed.append(op.dispatch_allowed())
        Twitch.set_paused(tw, True)
        tw.allowed.append(op.dispatch_allowed())
        Twitch.set_paused(tw, False)
        tw.allowed.append(op.dispatch_allowed())
        return points()

    tw.replies[READ] = read
    await check(tw)
    assert names(tw) == [READ] and tw.allowed == [True, False, False]
    assert not tw.bonus.ledger.path.exists()


@pytest.mark.asyncio
@pytest.mark.parametrize("reply", [
    points(None), points(channel="2"), {**points(), "errors": [{"message": "x"}]},
    points("sensitive details"), points("x" * 129), points(5), points(["sample-claim"]),
    {"data": {"community": None}}, {"data": None}, {}, [], "text", None,
    {"data": {"community": {"channel": {"id": "1", "self": None}}}},
    GQLException("sensitive-details"), RuntimeError("sensitive-details"),
])
async def test_an_unusable_reply_claims_nothing_and_the_next_check_still_runs(miner, caplog, reply):
    tw = miner
    tw.replies[READ] = reply
    await check(tw)
    assert names(tw) == [READ] and not tw.bonus.ledger.path.exists()
    assert "sensitive" not in caplog.text
    tw.replies[READ] = points()
    tw.clock[0] += 300
    await check(tw)
    assert names(tw) == [READ, READ, CLAIM]


@pytest.mark.asyncio
async def test_a_channel_without_channel_points_is_not_an_error(miner, caplog):
    miner.replies[READ] = {"data": {"community": {"channel": {"id": "1", "self": {"communityPoints": None}}}}}
    await check(miner)
    assert names(miner) == [READ] and not caplog.records


@pytest.mark.asyncio
async def test_no_claim_when_the_attempt_cannot_be_saved(miner, tmp_path):
    miner.bonus.ledger = IdleLedger(tmp_path / "missing" / "idle.sqlite3")
    await check(miner)
    assert names(miner) == [READ]


@pytest.mark.asyncio
@pytest.mark.parametrize("browser", [False, True])
@pytest.mark.parametrize("failure", ["late disable", "ambiguous"])
async def test_transport_withdraws_or_sends_the_claim_exactly_once(miner, browser, failure, tmp_path):
    tw = miner
    tw._state = State.IDLE
    tw.settings.proxy = ""
    auth = tw._auth_state
    auth._twitch = tw
    auth.headers = MagicMock(return_value={})
    auth.validate = AsyncMock(return_value=auth)
    auth.browser_active = browser
    http = HTTPClient(tw.settings, tw.gui, tw, ClientType.WEB)
    client = GQLClient(http, auth, ClientType.WEB)

    async def request(op):
        return points() if op["operationName"] == READ else await client.request(op)

    async def before_send(*args):
        if failure == "late disable":
            tw.settings.claim_bonus = False
        return SimpleNamespace(timeout=SimpleNamespace(total=10), request=send)

    tw.gql_request = request
    if browser:
        fake = transport()
        tw._browser = imported(tmp_path, [1000], fake)
        await tw._browser.install(bundle_data())
        await tw._browser.authenticate(login())
        tw._browser.authenticate = before_send
        fake.request = send = AsyncMock(side_effect=SessionError("AUTH"))
    else:
        http.get_session = before_send
        send = AsyncMock(side_effect=TimeoutError())
    await check(tw)
    tw.clock[0] += 300
    await check(tw)
    assert send.await_count == (failure == "ambiguous")


@pytest.mark.asyncio
async def test_watch_loop_claims_only_after_a_successful_watch_and_stops_for_drops(miner):
    tw = miner
    tw.idle.channel = None
    tw.settings.claim_bonus = False
    task = asyncio.create_task(tw.idle.until_drops())
    try:
        await tw.watched(2)
        assert tw.calls == []
        tw.settings.claim_bonus = True
        tw.unwatchable.update(("one", "two"))
        tw.idle.wake()
        await tw.watched(2)
        assert tw.calls == []
        tw.unwatchable.clear()
        claimed = asyncio.Event()

        async def claim(op):
            claimed.set()
            await asyncio.Event().wait()

        tw.replies[CLAIM] = claim
        tw.idle.wake()
        await asyncio.wait_for(claimed.wait(), timeout=5)
        # A slow claim does not hold up the watch requests.
        await tw.watched(2)
        tw.watching_channel.set(drops := object())
        assert await asyncio.wait_for(task, timeout=5) is drops
        assert tw.bonus._task is None and names(tw) == [READ, CLAIM]
        # Idle watching takes no place in the tracked channels.
        assert tw.channels == {}
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.asyncio
async def test_opt_in_is_off_strict_and_applied_only_after_saving(tmp_path, monkeypatch):
    path = tmp_path / "settings.json"
    monkeypatch.setattr("src.config.settings.SETTINGS_PATH", path)
    assert Settings().claim_bonus is False
    path.write_text('{"claim_bonus": "true", "join_raids": true, "join_raids_revision": 0}', encoding="utf-8")
    settings = Settings()
    assert settings.claim_bonus is False and settings.join_raids is True
    changed, wake = MagicMock(), MagicMock()
    manager = SettingsManager(
        AsyncMock(), settings, MagicMock(), on_change=changed, on_idle_change=wake, instance_id="a" * 32,
    )
    monkeypatch.setattr(web_app, "gui_manager", SimpleNamespace(settings=manager))
    with pytest.raises(ValueError):
        SettingsUpdate(claim_bonus=1)
    with pytest.raises(ValueError):
        manager.update_settings({"join_raids": False, "claim_bonus": None})
    with pytest.raises(web_app.HTTPException) as stale:
        await web_app.update_settings(SettingsUpdate(claim_bonus=True, idle_instance_id="b" * 32))
    assert stale.value.status_code == 422 and not settings.claim_bonus and settings.join_raids
    wake.assert_not_called()
    reply = await web_app.update_settings(SettingsUpdate(claim_bonus=True, idle_instance_id="a" * 32))
    assert reply["settings"]["claim_bonus"] is True and Settings().claim_bonus is True
    assert settings.claim_bonus_revision == 1 and settings.join_raids_revision == 0
    changed.assert_not_called()
    wake.assert_called_once_with()
    with monkeypatch.context() as patch:
        patch.setattr(Settings, "save", MagicMock(side_effect=OSError))
        with pytest.raises(OSError):
            manager.update_settings({"claim_bonus": False})
    assert settings.claim_bonus and settings.claim_bonus_revision == 1
    wake.assert_called_once_with()


@pytest.mark.parametrize("revision", [-1, 2**53, False, "1", None])
def test_invalid_saved_revision_turns_the_option_off(tmp_path, monkeypatch, revision):
    path = tmp_path / "settings.json"
    path.write_text(json.dumps({"claim_bonus": True, "claim_bonus_revision": revision}), encoding="utf-8")
    monkeypatch.setattr("src.config.settings.SETTINGS_PATH", path)
    settings = Settings()
    assert settings.claim_bonus is False and settings.claim_bonus_revision == 0


@pytest.mark.skipif(NODE is None, reason="Node.js is required for frontend tests")
def test_dashboard_saves_the_option_alone_and_restores_it_after_a_failure():
    run_javascript(
        ["updateSettingsUI", "toggleMiningHoursRange", "saveBooleanSetting", "saveAdvancedSetting"],
        PRIORITY_SETUP + r"""
const bonus = document.getElementById('claim-bonus');
const raid = document.getElementById('join-raids');
const initial = {games_to_watch: [], claim_bonus:false, claim_bonus_revision:0, join_raids:true, join_raids_revision:1};
updateSettingsUI(initial, true);
assert.ok(!bonus.disabled && !bonus.checked && raid.checked);
const writes = [];
let reply = {ok:true, json:async()=>({success:true, settings:{...initial,claim_bonus:true,claim_bonus_revision:1}})};
global.fetch = async (url, options) => { writes.push(JSON.parse(options.body)); return reply; };
(async () => {
    bonus.checked = true;
    await saveAdvancedSetting('claim_bonus');
    assert.ok(bonus.checked && !bonus.disabled && state.settings.claim_bonus);
    updateSettingsUI(initial);
    assert.ok(bonus.checked, 'an older snapshot must not undo the saved choice');
    bonus.checked = false;
    reply = {ok:false};
    await saveAdvancedSetting('claim_bonus');
    assert.ok(bonus.checked && raid.checked);
    assert.equal(document.getElementById('claim-bonus-error').hidden, false);
    assert.notEqual(document.getElementById('join-raids-error').hidden, false);
    assert.deepEqual(writes, [{claim_bonus:true}, {claim_bonus:false}]);
})().catch(error => { console.error(error); process.exitCode = 1; });
""",
    )
