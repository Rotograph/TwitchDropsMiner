"""Opt-in claims of the channel points bonus on one confirmed idle stream."""

from __future__ import annotations

import asyncio
import logging
import re
from time import monotonic
from typing import TYPE_CHECKING

from src.config import GQL_OPERATIONS
from src.services.idle_events import IdleEvents, send_once


if TYPE_CHECKING:
    from src.core.client import Twitch
    from src.services.idle_ledger import IdleLedger
    from src.services.idle_watch import IdleChannel, IdleWatch


logger = logging.getLogger("TwitchDrops")


class PointsBonus:
    """Own one cancellable check. Claim each bonus at most once, also across restarts."""

    CHECK_INTERVAL = 300  # seconds between reads, also after a channel switch or a new opt-in
    # An imported session sends one request at a time, so a hanging check holds up the others.
    TIMEOUT = 5

    def __init__(self, twitch: Twitch, idle: IdleWatch, ledger: IdleLedger) -> None:
        self._twitch = twitch
        self._idle = idle
        self.ledger = ledger
        self._task: asyncio.Task[None] | None = None
        self._channel: IdleChannel | None = None
        self._next_check = 0.0

    def cancel(self) -> None:
        """Stop immediately. Keep ownership until follow drains the request."""
        if self._task:
            self._task.cancel()

    async def follow(self, channel: IdleChannel | None) -> None:
        """Called after every successful watch, so a due check needs no timer of its own."""
        if self._task and (channel is not self._channel or self._task.done()):
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = self._channel = None
        user_id = IdleEvents.current_user(self._twitch)
        if (
            channel is not None and channel._stream is not None and user_id is not None
            and self._task is None and monotonic() >= self._next_check
            and self._idle.may_act(channel, "claim_bonus")
        ):
            self._channel = channel
            self._task = asyncio.create_task(self._check(channel, user_id, channel._stream.broadcast_id))

    async def _check(self, channel: IdleChannel, user_id: int, broadcast_id: int) -> None:
        def allowed() -> bool:
            return (
                user_id == IdleEvents.current_user(self._twitch)
                and channel._stream is not None and channel._stream.broadcast_id == broadcast_id
                and self._idle.may_act(channel, "claim_bonus")
            )

        try:
            try:
                response = await send_once(
                    self._twitch,
                    GQL_OPERATIONS["ChannelPointsContext"].with_variables({"channelLogin": channel.login}),
                    allowed,
                    timeout=self.TIMEOUT,
                )
            finally:
                # The transport can queue this read behind authentication. Count from
                # its completion, even if the reply was lost or the watch was cancelled.
                self._next_check = monotonic() + self.CHECK_INTERVAL
            if response is None or response.get("errors"):
                return
            answered = response["data"]["community"]["channel"]
            # Twitch sends no points object for a channel without channel points.
            points = answered["self"]["communityPoints"]
            bonus = points and points["availableClaim"]
            if not bonus or answered["id"] != str(channel.id):
                return
            claim_id = bonus["id"]
            if not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", claim_id) or not allowed():
                return
            # The reservation survives a lost reply, so the next check cannot claim it again.
            if not await self.ledger.reserve("bonus", user_id, claim_id):
                return
            await send_once(
                self._twitch,
                GQL_OPERATIONS["ClaimCommunityPoints"].with_variables(
                    {"input": {"claimID": claim_id, "channelID": str(channel.id)}}
                ),
                allowed,
                timeout=self.TIMEOUT,
            )
        except Exception as exc:
            # A failed optional check must not expose its payload in a task traceback.
            logger.warning("Channel points check failed (%s)", type(exc).__name__)
