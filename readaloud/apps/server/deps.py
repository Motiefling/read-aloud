"""What the server needs from the outside world, gathered in one object so tests can swap
any of it. Built by ``compat_app.build_deps`` from config; tests pass their own."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable

from ...adapters.audio.mp3_in_mp4 import Mp3InMp4
from ...adapters.documents.registry import document_readers
from ...adapters.identity.tailscale import TailscaleIdentity
from ...adapters.persistence.sqlite import SqliteStore
from ...adapters.storage.datadir import DataDirStore
from ...adapters.tts.kokoro_voices import VOICES
from ...base.clock import Clock, SystemClock, format_ts
from ...base.config import UploadSettings
from ...base.models import ListedVoice, VoicePreset
from ...base.vocab import WorkKind
from ...core.ports.document import Document, DocumentReader
from ...core.ports.source import BookLink
from ...core.validation import ValidationConfig
from .sample_desk import SampleDesk
from .seekable_audio import SeekableFiles
from .title_desk import TitleDesk


def _scan_desk():
    from .scan_desk import ScanDesk       # it needs what needs this module
    return ScanDesk()


@dataclass
class ServerDeps:
    store: SqliteStore
    files: DataDirStore
    render_preset: Callable[[], VoicePreset]          # the config's voice; people choose their own (narration.py)
    listed_voices: dict[str, ListedVoice] = field(default_factory=lambda: {v.id: v for v in VOICES})    # the engine's own
    voices_beyond: set[tuple[str, str]] = field(default_factory=set)     # (worker, preset) already warned about
    wake: Callable[[], None] = lambda: None           # nudge the (old) worker that the queue changed
    scrape_and_store: Callable[..., Awaitable[Any]] | None = None
    scrape_additional_chapters: Callable[..., Awaitable[Any]] | None = None
    check_for_updates: Callable[[str], Awaitable[bool]] | None = None
    identity: TailscaleIdentity = field(default_factory=TailscaleIdentity)   # dev default: no login -> 'local'
    clock: Clock = SystemClock()
    legacy_source_lang: str = "zh"                    # the old API only adds Chinese web novels
    lease_seconds: dict[str, int] = field(default_factory=lambda: {"acquire": 300, "translate": 600, "render": 600})
    max_attempts: int = 3
    long_poll_max_seconds: int = 30
    translate_config: dict[str, Any] = field(default_factory=dict)   # stage config snapshot sent with leases
    say_titles: bool = True                           # narrations begin with the chapter's number and title
    validation: ValidationConfig = field(default_factory=ValidationConfig)
    acquire_source: Callable[[str], Any] | None = None   # url -> Source adapter; enables the acquire pool (step 9)
    read_link: Callable[[str], BookLink] = BookLink      # what a link's site says about it; raises SourceRefused
    acquire_delay_s: float = 1.5
    acquire_wake: Callable[[], None] = lambda: None
    control: dict[str, Any] = field(default_factory=lambda: {"gaming": "auto", "workers": {}, "seen": {}})   # gaming mode (F)
    worker_offline_after_s: int = 60
    ready_ahead: int = 25                             # chapters kept ready ahead of a listener who chose no number
    ready_ahead_choices: tuple[int, ...] = (10, 25, 50)
    internal_token: str | None = None                 # /internal needs it when set (D13); None = dev, open
    site_aliases: dict[str, str] = field(default_factory=dict)   # alias host -> canonical host (D16)
    sites: list[str] = field(default_factory=list)    # the sites books can be added from; empty = not known
    site_kinds: dict[str, WorkKind] = field(default_factory=dict)    # site -> what it has; missing = web novels
    document_readers: tuple[DocumentReader, ...] = field(default_factory=document_readers)   # files people can add
    uploads: UploadSettings = field(default_factory=UploadSettings)

    seekable: SeekableFiles = field(default_factory=lambda: SeekableFiles(Mp3InMp4()))
    titles: TitleDesk = field(default_factory=TitleDesk)
    samples: SampleDesk = field(default_factory=SampleDesk)
    stops_leased: dict[str, Any] = field(default_factory=dict)       # lease id -> the stop points its text was cut with
    scans: Any = field(default_factory=_scan_desk)
    looked_into: tuple[str, Document] | None = None   # (hash, contents) of the file somebody is choosing a part of

    @property
    def known_hosts(self) -> list[str]:
        """Of the sites that can be read, other addresses included. Empty: not known."""
        return [*self.sites, *self.site_aliases] if self.sites else []

    def now(self) -> str:
        return format_ts(self.clock.now())
