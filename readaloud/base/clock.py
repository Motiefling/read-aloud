"""Time, behind a small interface so queue rules can be tested with a fake clock.

Timestamps are stored as UTC text ``YYYY-MM-DD HH:MM:SS``, the same format SQLite's
``CURRENT_TIMESTAMP`` wrote in the old schema, so migrated and new rows compare and sort
the same way.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Protocol

TS_FORMAT = "%Y-%m-%d %H:%M:%S"


class Clock(Protocol):
    def now(self) -> datetime: ...


class SystemClock:
    def now(self) -> datetime:
        return datetime.now(timezone.utc).replace(microsecond=0)


class FakeClock:
    """A clock that only moves when told to."""

    def __init__(self, start: datetime | str = "2026-01-01 00:00:00") -> None:
        self._now = parse_ts(start) if isinstance(start, str) else start

    def now(self) -> datetime:
        return self._now

    def advance(self, seconds: float = 0, **kw: float) -> datetime:
        self._now += timedelta(seconds=seconds, **kw)
        return self._now

    def set(self, when: datetime | str) -> None:
        self._now = parse_ts(when) if isinstance(when, str) else when


def format_ts(when: datetime) -> str:
    if when.tzinfo is not None:
        when = when.astimezone(timezone.utc)
    return when.strftime(TS_FORMAT)


def parse_ts(text: str) -> datetime:
    return datetime.strptime(text[:19].replace("T", " "), TS_FORMAT).replace(tzinfo=timezone.utc)
