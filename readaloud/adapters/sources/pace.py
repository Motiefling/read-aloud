"""How often a site is asked. Shared by everything that asks it, since a fetcher lives only as long as one book takes."""

from __future__ import annotations

import asyncio
import time

from ...core.ports.source import SiteBusy

LEAST_REST_S, LONGEST_REST_S = 60.0, 3600.0


def asked_to_wait(retry_after: str | None) -> float:
    """A ``Retry-After`` header in seconds. It can also be a date, or missing: then the least."""
    seconds = float(retry_after) if (retry_after or "").strip().isdigit() else 0.0
    return min(max(seconds, LEAST_REST_S), LONGEST_REST_S)


class Pace:
    def __init__(self, interval_s: float = 0.0, *, clock=time.monotonic, sleep=asyncio.sleep) -> None:
        self.interval_s, self.clock, self.sleep = interval_s, clock, sleep
        self.next_at = self.rests_until = 0.0
        self.why = ""

    async def turn(self) -> None:
        """Waits for the next request's turn. Raises ``SiteBusy`` while the site wants to be left alone."""
        now = self.clock()
        if now < self.rests_until:
            raise self._busy(self.rests_until - now, asked=False)
        at = max(now, self.next_at)
        self.next_at = at + self.interval_s              # taken before waiting, so two who wait don't go at once
        if at > now:
            await self.sleep(at - now)

    def rest(self, seconds: float, why: str) -> SiteBusy:
        self.rests_until, self.why = self.clock() + seconds, why
        return self._busy(seconds, asked=True)

    def _busy(self, seconds: float, asked: bool) -> SiteBusy:
        return SiteBusy(f"The site is busy or down ({self.why}). Try again later.", seconds, asked=asked)


_PACES: dict[str, Pace] = {}


def pace_of(site: str, interval_s: float | None) -> Pace:
    pace = _PACES.setdefault(site, Pace())
    pace.interval_s = interval_s or 0.0
    return pace
