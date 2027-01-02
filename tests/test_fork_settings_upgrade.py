"""A settings.json this fork saved before it merged upstream's idle watching keeps every value."""

import json

import pytest

from src.config import settings as settings_module
from src.config.settings import Settings, default_settings


# All keys of the fork's settings.json before the merge, with values other than the defaults.
SAVED = {
    "allow_unlinked_campaigns": True,
    "auto_claim": {"enabled": False, "games": {"123": True}, "campaigns": {"camp-1": False}},
    "auto_claim_revision": 4,
    "connection_quality": 3,
    "dark_mode": True,
    "discord_webhook_url": "https://discord.com/api/webhooks/123456789012345678/sample-token",
    "drop_name_blacklist": ["(JP)"],
    "claim_channel_points": False,
    "share_watch_streaks": True,
    "excluded_games": ["Sample Game"],
    "excluded_games_revision": 7,
    "games_to_watch": ["First Game", "Second Game"],
    "idle_channels": ["alpha", "beta_2", "gamma"],
    "idle_channel_options": {
        "alpha": {"predictions": True, "chat": False, "raids": True},
        "gamma": {"predictions": False, "streak_only": True, "points_limit": 50000},
    },
    "idle_priority": "points_low",
    "idle_streak_first": False,
    "streak_recovery": False,
    "follow_raids": True,
    "predictions_enabled": True,
    "prediction_strategy": "fixed",
    "prediction_percent": 12,
    "prediction_max_points": 2500,
    "prediction_max_pool_percent": 25,
    "prediction_min_balance": 3000,
    "prediction_min_voters": 15,
    "prediction_min_odds": 1.75,
    "prediction_timing": "percent",
    "prediction_delay_seconds": 9,
    "prediction_timer_percent": 80,
    "prediction_fixed_option": 2,
    "claim_moments": False,
    "join_chat": True,
    "watch_slots": 2,
    "language": "Nederlandse",
    "last_notified_releases": {"telegram": "v1.2.3", "discord": "v1.2.3"},
    "prefer_followed_channels": True,
    "prefer_small_streamers": True,
    "priority_list_only": False,
    "reward_priority": ["BADGE", "EMOTE", "DIRECT_ENTITLEMENT", "UNKNOWN"],
    "inventory_filters": {
        "game_name_search": ["First Game"], "show_active": True, "show_benefit_badge": False,
        "show_benefit_emote": False, "show_benefit_item": False, "show_benefit_other": False,
        "show_expired": True, "show_finished": True, "link_status": "linked", "show_upcoming": False,
    },
    "inventory_list_view": True,
    "inventory_group_by_game": True,
    "inventory_group_by_game_revision": 3,
    "minimum_refresh_interval_minutes": 45,
    "mining_benefits": {"BADGE": False, "DIRECT_ENTITLEMENT": True, "EMOTE": False, "UNKNOWN": False},
    "mining_hours": {"mode": "range", "start": "09:30", "end": "23:15"},
    "mining_opt_ins_revision": 6,
    "notification_events": {
        "drop_claimed": False, "new_release": True, "campaign_ending": True, "mining_problems": True,
    },
    "notification_events_revision": 2,
    "proxy": "http://127.0.0.1:8080",
    "telegram_bot_token": "sample-token",
    "telegram_chat_id": "42",
}
# Keys upstream added; the merge may not turn any of them on.
ADDED = {
    "preferred_channels": [], "preferred_channels_revision": 0,
    "preferred_stream_tags": [], "preferred_stream_tags_revision": 0,
    "ignored_campaigns": [], "cross_game_rewards": [], "cross_game_rewards_revision": 0,
}


@pytest.fixture
def path(tmp_path, monkeypatch):
    target = tmp_path / "settings.json"
    monkeypatch.setattr(settings_module, "SETTINGS_PATH", target)
    return target


def test_the_saved_file_has_every_key_with_its_own_value():
    assert SAVED.keys() | ADDED.keys() == default_settings.keys()
    assert [key for key in SAVED if SAVED[key] == default_settings[key]] == []
    assert {key: default_settings[key] for key in ADDED} == ADDED


def test_every_saved_value_survives_a_load_and_a_save(path):
    path.write_text(json.dumps(SAVED), encoding="utf-8")
    settings = Settings()
    assert vars(settings) == SAVED | ADDED
    settings.save()
    assert json.loads(path.read_text(encoding="utf-8")) == SAVED | ADDED
    assert vars(Settings()) == SAVED | ADDED


@pytest.mark.parametrize("revisions", [
    {}, {"join_chat_revision": "bad", "idle_channels_revision": -1}, {"join_chat_revision": None, "join_raids": False},
])
def test_opt_ins_do_not_need_a_revision(path, revisions):
    # upstream turns an opt-in off when its "<key>_revision" is missing or invalid; the fork never saved one
    path.write_text(json.dumps(SAVED | revisions), encoding="utf-8")
    assert vars(Settings()) == SAVED | ADDED
