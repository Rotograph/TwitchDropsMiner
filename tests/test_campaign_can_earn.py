"""Which channels can earn a campaign, for every combination of its conditions."""

from datetime import UTC, datetime, timedelta
from itertools import product
from types import SimpleNamespace

import pytest

from src.models.campaign import DropsCampaign


GAME, OTHER = "game", "other"


class _Game(str):
    special = False

    def is_special(self) -> bool:
        return self.special


def _campaign(*, valid: bool, started: bool, ended: bool, acl: bool, special: bool):
    campaign = object.__new__(DropsCampaign)
    now = datetime.now(UTC)
    game = _Game(GAME)
    game.special = special
    for name, value in {
        "_valid": valid, "game": game,
        "starts_at": now + timedelta(hours=-2 if started else 1),
        "ends_at": now + timedelta(hours=-1 if ended else 2),
        "allowed_channels": ["listed"] if acl else [],
    }.items():
        setattr(campaign, name, value)
    return campaign


class _Channel(SimpleNamespace):
    def __eq__(self, other: object) -> bool:
        return other == self.name

    __hash__ = None


@pytest.mark.parametrize("ignore_status", [False, True])
def test_every_condition_counts(monkeypatch, ignore_status):
    checked = 0
    for eligible, valid, started, ended, acl, special in product((False, True), repeat=6):
        monkeypatch.setattr(DropsCampaign, "eligible", property(lambda _self, value=eligible: value))
        campaign = _campaign(valid=valid, started=started, ended=ended, acl=acl, special=special)
        runs = eligible and valid and started and not ended
        assert campaign._base_can_earn() is runs
        for listed, game, online in product((False, True), (None, GAME, OTHER), (False, True)):
            channel = _Channel(name="listed" if listed else "unlisted", game=game, online=online)
            plays = ignore_status or game == GAME or (online and special and acl)
            assert campaign._base_can_earn(channel, ignore_status) is (runs and (listed or not acl) and plays)
            checked += 1
    assert checked == 768


def test_a_channel_of_another_game_needs_no_clock(monkeypatch):
    def clock(_self):
        raise AssertionError("asked whether the campaign runs")

    campaign = _campaign(valid=True, started=True, ended=False, acl=False, special=False)
    monkeypatch.setattr(DropsCampaign, "eligible", property(lambda _self: True))
    monkeypatch.setattr(DropsCampaign, "active", property(clock))
    assert campaign._base_can_earn(_Channel(name="x", game=OTHER, online=True)) is False
