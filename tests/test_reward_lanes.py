"""Evolving badges: Twitch counts only the badge equipped on a track, so TDM equips the one it mines."""
from datetime import timedelta
from unittest.mock import AsyncMock

import pytest

from src.api.gql_client import _private_discovery
from src.exceptions import GQLException, GQLServerError, RequestInvalid
from src.models import RewardCampaign
from src.services.inventory_service import InventoryService
from tests.test_reward_campaigns import _channel, _data, _group, _iso, _twitch


TRACK = "pokemon#t"
READING = {"status": "IN_PROGRESS", "currentMinutesWatched": 0, "grantCount": 0}


class Account:
    """A Twitch account with two started badge lines on one track."""

    def __init__(self, *, equipped=None, lanes=("evo", "holiday"), swap=None):
        self.equipped, self.swap = equipped, swap
        self.minutes = {"evo": 0, "holiday": 0}
        self.lanes, self.asked, self.sent, self.private = lanes, [], [], []
        self.twitch = _twitch()
        self.twitch._drops, self.twitch.inventory, self.twitch._mnt_triggers = {}, [], []
        self.twitch.gql_request = AsyncMock(side_effect=self.request)
        self.service = InventoryService(self.twitch)
        self.evo, self.holiday = self.campaign("evo", 30), self.campaign("holiday", 60)

    def campaign(self, name, days):
        data = _data([_group(name, goal=20)]) | {"id": f"c-{name}", "name": name, "endsAt": _iso(timedelta(days=days))}
        campaign = RewardCampaign.from_reward_campaign(self.twitch, data, {name: READING}, "uid")
        self.twitch._campaigns[campaign.id] = campaign
        return campaign

    async def request(self, op):
        self.private.append(_private_discovery.get())
        if op.get("operationName") == "SetProgressionTrackSelection":
            assert op.single_attempt
            if not op.dispatch_allowed():
                raise RequestInvalid()
            self.sent.append(op["variables"]["input"])
            if isinstance(self.swap, Exception):
                raise self.swap
            if self.swap is None:
                self.equipped = op["variables"]["input"]["lane"]
            return {"data": {"setTrackSelection": {"error": self.swap}}}
        self.asked.append(op["query"].split("(")[0].split("{")[0].split()[1])
        if "trackSelections" in op["query"]:
            assert op["variables"] == {"tracks": [TRACK]}
            return {"data": {"trackSelections": [{"track": TRACK, "lane": self.equipped}] if self.equipped else []}}
        groups = [{"id": name, "self": READING | {"currentMinutesWatched": self.minutes[name]}} for name in self.minutes]
        for group in groups:
            if group["id"] in self.lanes:
                group |= {"track": TRACK, "lane": f"lane-{group['id']}"}
        return {"data": {"currentUser": {"inventory": {
            "viewerRewardDropCampaignsInProgress": [{"id": "c", "rewardGroups": groups}]}}}}

    async def tick(self, *campaigns, is_current=None):
        """One minute of watching: only the equipped line counts."""
        for name in self.minutes:
            self.minutes[name] += self.equipped == f"lane-{name}"
        return await self.service.refresh_reward_progress(
            list(campaigns or (self.holiday, self.evo)), _channel(self.twitch), is_current)


def drop(campaign):
    return next(iter(campaign.drops))


@pytest.mark.asyncio
async def test_the_badge_of_the_campaign_that_ends_first_is_equipped_and_earns():
    account = Account()
    for _ in range(17):
        assert await account.tick() is True
    assert account.sent == [{"track": TRACK, "lane": "lane-evo"}]
    assert drop(account.evo).real_current_minutes == 16
    # the other line cannot earn now: no estimate runs, so it is not held as uncredited
    assert (drop(account.holiday).real_current_minutes, drop(account.holiday).extra_current_minutes) == (0, 0)
    assert account.service._reward_ledger.uncredited == {}
    assert all(account.private)  # account data stays out of the raw GraphQL log
    assert account.asked.count("RewardCampaignLanes") == account.asked.count("RewardTrackSelections") == 1


@pytest.mark.asyncio
async def test_a_badge_the_viewer_equipped_stays():
    account = Account(equipped="lane-holiday")
    await account.tick()
    assert account.sent == [] and drop(account.holiday).real_current_minutes == 1


@pytest.mark.asyncio
async def test_the_next_line_is_equipped_once_the_first_is_done_for_the_day():
    account = Account()
    await account.tick()
    await account.tick(account.holiday)
    await account.tick(account.holiday)
    assert [swap["lane"] for swap in account.sent] == ["lane-evo", "lane-holiday"]
    assert drop(account.holiday).real_current_minutes == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("swap", [{"code": "NO"}, GQLException("no"), GQLServerError("maybe"), TimeoutError()])
async def test_a_failed_swap_is_sent_once_per_inventory_load_and_leaves_nothing_out(swap):
    account = Account(swap=swap)
    for _ in range(3):
        assert await account.tick() is True
    assert len(account.sent) == 1
    assert [drop(c).extra_current_minutes for c in (account.evo, account.holiday)] == [3, 3]
    account.service._clear_inventory_state()
    account.twitch._campaigns |= {c.id: c for c in (account.evo, account.holiday)}
    account.swap = None
    await account.tick()
    assert len(account.sent) == 2 and account.equipped == "lane-evo"


@pytest.mark.asyncio
@pytest.mark.parametrize("when", ["before", "queued", "reload"])
async def test_nothing_is_equipped_once_the_channel_or_inventory_changed(when):
    account = Account()
    answers = iter([False] if when == "before" else [True] + [False] * 9)
    if when == "reload":
        request = account.request

        async def reload(op):
            if op.get("operationName"):
                account.service._clear_inventory_state()
            return await request(op)

        account.twitch.gql_request.side_effect = reload
    await account.tick(is_current=None if when == "reload" else lambda: next(answers, False))
    assert account.sent == []
    # nothing reached Twitch, so the next watched channel still equips it
    account.twitch.gql_request.side_effect = account.request
    account.twitch._campaigns |= {c.id: c for c in (account.evo, account.holiday)}
    await account.tick()
    assert account.equipped == "lane-evo"


@pytest.mark.asyncio
@pytest.mark.parametrize("lanes", [(), ("holiday",)])
async def test_a_campaign_without_a_badge_line_is_untouched(lanes):
    account = Account(lanes=lanes)
    await account.tick(account.evo)
    assert account.sent == [] and "RewardTrackSelections" not in account.asked
    assert drop(account.evo).extra_current_minutes == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("reply", [None, {}, {"data": None}, {"data": {}}, {"data": {
    "currentUser": None, "trackSelections": None, "setTrackSelection": None}}, TimeoutError(), GQLException("no")])
@pytest.mark.parametrize("broken", ["Lanes", "Selections", "SetProgressionTrackSelection"])
async def test_a_bad_answer_never_stops_the_progress_of_what_is_mined(broken, reply):
    account = Account()

    async def request(op):
        if broken not in (op.get("operationName") or op["query"].split("(")[0].split("{")[0].strip()):
            return await account.request(op)
        if isinstance(reply, Exception):
            raise reply
        return reply

    account.twitch.gql_request.side_effect = request
    account.minutes["evo"] = 7
    for _ in range(2):
        assert await account.tick() is True
    assert drop(account.evo).real_current_minutes == 7 and account.sent == []


@pytest.mark.asyncio
async def test_a_withdrawn_swap_does_not_forget_the_badge_the_viewer_equipped():
    account = Account(equipped="lane-holiday")
    answers = iter([True])
    await account.tick(account.evo, is_current=lambda: next(answers, False))
    await account.tick()
    assert account.sent == [] and account.equipped == "lane-holiday"


def evolving(account):
    account.twitch.wanted_games = [account.evo.game]
    account.twitch.inventory[:] = [account.holiday, account.evo]
    return account.service.evolves_badge(_channel(account.twitch))


@pytest.mark.asyncio
async def test_a_badge_evolves_only_while_its_equipped_line_can_earn():
    account = Account()
    assert not evolving(account)  # nothing is read yet
    await account.tick()
    assert evolving(account)
    account.twitch.wanted_games = []
    assert not account.service.evolves_badge(_channel(account.twitch))
    account.evo.can_earn = lambda *args, **kwargs: False  # done for the day
    assert not evolving(account)  # the other line can earn, but is not equipped
    await account.tick(account.holiday)
    assert evolving(account)  # now it is


@pytest.mark.asyncio
@pytest.mark.parametrize("account", [
    Account(lanes=()),  # a reward without a badge line
    Account(swap="NOT_ALLOWED"),  # no line is equipped
], ids=["no line", "refused"])
async def test_nothing_evolves_without_an_equipped_line(account):
    await account.tick()
    assert not evolving(account)


@pytest.mark.asyncio
async def test_only_the_equipped_badge_still_evolves_after_an_inventory_reload():
    account = Account()
    await account.tick()
    account.service._clear_inventory_state()
    assert evolving(account)  # the lines are read again only with the next progress read
    account.evo.can_earn = lambda *args, **kwargs: False
    assert not evolving(account)


@pytest.mark.asyncio
@pytest.mark.parametrize("withdrawn", [False, True])
async def test_a_badge_that_cannot_be_equipped_again_evolves_no_longer(withdrawn):
    account = Account()
    await account.tick()
    account.service._clear_inventory_state()
    account.equipped = None  # the viewer took it off meanwhile
    account.swap = None if withdrawn else "NOT_ALLOWED"
    await account.tick(is_current=(lambda: False) if withdrawn else None)
    assert account.equipped is None and not evolving(account)
