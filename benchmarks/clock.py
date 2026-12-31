"""A clock that runs SPEED times faster, so one simulated hour of mining takes minutes."""

from __future__ import annotations

import datetime as _datetime
import selectors
import time
from collections import Counter


_wall, _monotonic = time.time, time.monotonic


class SimClock:
    """Simulated wall time, shared by the miner and the fake Twitch through the same start time."""

    def __init__(self, start: float, speed: float):
        self.start, self.speed = start, speed

    def time(self) -> float:
        return self.start + (_wall() - self.start) * self.speed

    def install(self) -> Counter:
        """Replace this process's clocks before the miner is imported; returns the event loop counters.

        asyncio reads time.monotonic for its timers, so only the wait inside select() needs dividing.
        """
        base, speed, clock = _monotonic(), self.speed, self
        time.time = self.time
        time.monotonic = lambda: base + (_monotonic() - base) * speed
        real = _datetime.datetime

        class SimDatetime(real):
            @classmethod
            def now(cls, tz=None):
                return cls.fromtimestamp(clock.time(), tz)

            @classmethod
            def utcnow(cls):
                return cls.fromtimestamp(clock.time(), _datetime.UTC).replace(tzinfo=None)

        if speed != 1:
            _datetime.datetime = SimDatetime
        counts: Counter = Counter()
        select = selectors.DefaultSelector.select

        def scaled_select(selector, timeout=None):
            counts["wakeups"] += 1
            if timeout is not None and timeout > 0:
                counts["sleeps"] += 1
                timeout /= speed
            return select(selector, timeout)

        selectors.DefaultSelector.select = scaled_select
        return counts
