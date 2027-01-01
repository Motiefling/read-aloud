"""How often a site is asked. Shared by everything that asks it, since a fetcher lives only as long as one book takes."""

from __future__ import annotations

import asyncio
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

from ...core.ports.source import SiteBusy

LEAST_REST_S, LONGEST_REST_S = 60.0, 3600.0


def asked_to_wait(retry_after: str | None) -> float:
    """A ``Retry-After`` header in seconds: it holds a number of them, or a date. Without one, the least."""
    said = (retry_after or "").strip()
    try:
        seconds = float(said) if said.isdigit() else (parsedate_to_datetime(said) - datetime.now(timezone.utc)).total_seconds()
    except (ValueError, TypeError):                      # missing, or not a date with a time zone
        seconds = 0.0
    return min(max(seconds, LEAST_REST_S), LONGEST_REST_S)


class Pace:
    def __init__(self, interval_s: float = 0.0, *, clock=time.monotonic, sleep=asyncio.sleep) -> None:
        self.interval_s, self.clock, self.sleep = interval_s, clock, sleep
        self.next_at = self.rests_until = 0.0
        self.why, self.times = "", 0

    async def turn(self) -> None:
        """Waits for the next request's turn. Raises ``SiteBusy`` while the site wants to be left alone."""
        self._check()
        now = self.clock()
        at = max(now, self.next_at)
        self.next_at = at + self.interval_s              # taken before waiting, so two who wait don't go at once
        if at > now:
            await self.sleep(at - now)
            self._check()                                # somebody else may have been told to wait meanwhile

    def _check(self) -> None:
        now = self.clock()
        if now < self.rests_until:
            raise self._busy(self.rests_until - now, asked=False)

    def answered(self) -> None:
        self.times = 0

    def rest(self, seconds: float, why: str) -> SiteBusy:
        """For everybody who asks this site, and twice as long each time in a row, up to an hour."""
        self.times += 1
        seconds = max(seconds, min(seconds * 2 ** (self.times - 1), LONGEST_REST_S))
        self.rests_until, self.why = max(self.rests_until, self.clock() + seconds), why      # never cut short
        return self._busy(seconds, asked=True)

    def _busy(self, seconds: float, asked: bool) -> SiteBusy:
        return SiteBusy(f"The site is busy or down ({self.why}). Try again later.", seconds, asked=asked)


_PACES: dict[str, Pace] = {}


def pace_of(site: str, interval_s: float | None) -> Pace:
    pace = _PACES.setdefault(site, Pace())
    pace.interval_s = interval_s or 0.0
    return pace
