"""What the server needs from the outside world, gathered in one object so tests can swap
any of it. Built by ``compat_app.build_deps`` from config; tests pass their own."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Awaitable, Callable

from ...adapters.identity.tailscale import TailscaleIdentity
from ...adapters.persistence.sqlite import SqliteStore
from ...adapters.storage.datadir import DataDirStore
from ...base.clock import Clock, SystemClock, format_ts
from ...base.models import VoicePreset


@dataclass
class ServerDeps:
    store: SqliteStore
    files: DataDirStore
    render_preset: Callable[[], VoicePreset]          # preset recorded for renders the old worker reports
    wake: Callable[[], None] = lambda: None           # nudge the (old) worker that the queue changed
    scrape_and_store: Callable[..., Awaitable[Any]] | None = None
    scrape_additional_chapters: Callable[..., Awaitable[Any]] | None = None
    check_for_updates: Callable[[str], Awaitable[bool]] | None = None
    identity: TailscaleIdentity = TailscaleIdentity()
    clock: Clock = SystemClock()
    legacy_source_lang: str = "zh"                    # the old API only adds Chinese web novels

    def now(self) -> str:
        return format_ts(self.clock.now())
