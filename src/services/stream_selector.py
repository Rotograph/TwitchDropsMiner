from collections.abc import Iterable, Iterator
from datetime import UTC, datetime

from src.config.constants import MINING_LOOKAHEAD
from src.config.reward_priority import CrossGameRewards, RewardPriority
from src.config.settings import Settings
from src.models.campaign import DropsCampaign
from src.models.drop import TimedDrop
from src.models.game import Game
from src.services.game_order import TemporaryGameOrder


class StreamSelector:
    @staticmethod
    def iter_wanted_drop_benefits(
        drops: Iterable[TimedDrop], mining_benefits: dict[str, bool], now: datetime,
    ) -> Iterator[tuple[TimedDrop, list[str]]]:
        """Yield queue-eligible drops and wanted benefits, including sequential rewards."""
        for drop in drops:
            if (
                not drop.is_watch_drop
                or drop.is_claimed
                or drop.ends_at <= now
                or not drop.is_mineable
                or drop.awaiting_account_link
                or drop.claim_held is True
                or drop.claim_refused is True
                or drop.waiting_for_claim is True
            ):
                continue

            filtered_benefits = drop.get_wanted_unclaimed_benefits(mining_benefits)

            if filtered_benefits:
                yield drop, filtered_benefits

    def _get_wanted_drops(
        self, campaign: DropsCampaign, mining_benefits: dict[str, bool], now: datetime,
        policy: RewardPriority | None = None,
    ) -> list[dict]:
        restricted = policy is not None and CrossGameRewards.active(policy.settings)
        targets = campaign.mining_targets if restricted else campaign.drops
        drops = list(self.iter_wanted_drop_benefits(targets, mining_benefits, now))
        if policy is not None and policy.enabled:
            drops.sort(key=lambda entry: policy.eligible_drop_key(entry[0]))
        return [
            {
                "id": drop.id,
                "name": drop.name,
                "benefits": benefits,
                "image_url": next(
                    (b.image_url for b in drop.benefits if b.is_wanted(mining_benefits) and b.image_url), None
                ),
                "current_minutes": drop.current_minutes,
                "required_minutes": drop.required_minutes,
                "progress": drop.progress,
            }
            for drop, benefits in drops
        ]

    def _get_wanted_campaigns(
        self, campaigns: Iterable[DropsCampaign], benefits: dict[str, bool], policy: RewardPriority,
        now: datetime, stamp: datetime,
    ) -> Iterator[tuple[Game, dict]]:
        """Yield the queue entry of each campaign with a wanted drop before the stamp."""
        for campaign in campaigns:
            if campaign.can_earn_within(stamp) and (
                drops := self._get_wanted_drops(campaign, benefits, now, policy)
            ):
                yield campaign.game, {
                    "id": campaign.id, "name": campaign.name, "url": campaign.campaign_url, "drops": drops,
                }

    @staticmethod
    def _game_entry(game: Game, name: str, campaigns: list[dict]) -> dict:
        return {
            "game_id": game.id, "game_name": name, "game_icon": game.box_art_url, "game_obj": game,
            "campaigns": campaigns,
        }

    def _get_wanted_game_tree(
        self, settings: Settings, campaigns: list[DropsCampaign],
        order: TemporaryGameOrder | None = None,
    ) -> list[dict]:
        """
        Get the hierarchical tree of wanted items (Games -> Campaigns -> Drops -> Benefits).
        Include campaigns available within an hour, with selected games first. A
        temporary dashboard order, when set, takes precedence over every other rule.
        """
        queue: dict[int, dict] = {}
        policy = RewardPriority(settings)
        now = datetime.now(UTC)
        next_hour = now + MINING_LOOKAHEAD

        for game_name in settings.games_to_watch:
            matching = [campaign for campaign in campaigns if campaign.game.name.lower() == game_name.lower()]
            entries = [
                entry for _, entry in
                self._get_wanted_campaigns(matching, settings.mining_benefits, policy, now, next_hour)
            ]
            if entries:
                first = matching[0].game
                queue.setdefault(first.id, self._game_entry(first, game_name, entries))

        if benefits := CrossGameRewards.unlisted(settings):
            # The Mining list wins: its games are queued before this fallback runs.
            listed = {name.lower() for name in settings.games_to_watch}
            excluded = {name.casefold() for name in getattr(settings, "excluded_games", [])}
            others = sorted(
                (campaign for campaign in campaigns
                 if campaign.game.name.lower() not in listed and campaign.game.name.casefold() not in excluded
                 and campaign.game.id not in queue),
                key=lambda campaign: (campaign.ends_at, campaign.game.name.lower()),
            )
            for other, entry in self._get_wanted_campaigns(others, benefits, policy, now, next_hour):
                queue.setdefault(other.id, self._game_entry(other, other.name, []))["campaigns"].append(entry)

        wanted_games = list(queue.values())
        if policy.enabled:
            selected = {name.lower() for name in settings.games_to_watch}
            def key(game):
                eligible = [campaign for campaign in campaigns
                            if campaign.game == game['game_obj'] and campaign.can_earn_within(next_hour)]
                return (0 if game['game_name'].lower() in selected else 1,
                        min((policy.campaign_key(campaign) for campaign in eligible),
                            default=(len(policy.TYPES), float('inf'))))
            wanted_games.sort(key=key)
            by_id = {campaign.id: campaign for campaign in campaigns}
            for game in wanted_games:
                game["campaigns"].sort(key=lambda entry: policy.campaign_key(by_id[entry["id"]]))
        if isinstance(order, TemporaryGameOrder) and order.active:
            # Stable: games outside the temporary order keep their default sequence.
            wanted_games.sort(key=lambda game: order.rank(game["game_name"]))
        return wanted_games

    def get_wanted_game_tree(
        self, settings: Settings, campaigns: list[DropsCampaign],
        order: TemporaryGameOrder | None = None,
    ) -> list[dict]:
        return [
            {**game, "game_obj": None}
            for game in self._get_wanted_game_tree(settings, campaigns, order)
        ]

    def get_wanted_games(
        self, settings: Settings, campaigns: list[DropsCampaign],
        order: TemporaryGameOrder | None = None,
    ) -> list[Game]:
        return [game["game_obj"] for game in self._get_wanted_game_tree(settings, campaigns, order)]
