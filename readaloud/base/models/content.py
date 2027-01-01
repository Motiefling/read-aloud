"""Content: stored once, shared by every user."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from ..vocab import AcquireState, Alignment, Stage, StageState, Visibility, WorkKind


@dataclass(frozen=True, slots=True)
class Work:
    id: str
    title: str
    source_lang: str
    kind: WorkKind
    created_at: str
    updated_at: str
    original_title: str | None = None
    author: str | None = None
    target_lang: str = "en"
    cover_key: str | None = None
    acquire_state: AcquireState = AcquireState.PENDING
    removed_at: str | None = None
    visibility: Visibility = Visibility.CATALOG   # catalog: everyone can browse it; private: added_by only
    added_by: str | None = None                   # user id of whoever added it

    @property
    def needs_translation(self) -> bool:
        return self.source_lang != self.target_lang


@dataclass(frozen=True, slots=True)
class WorkSource:
    """How a work is recognized again: one canonical identity per source adapter."""
    work_id: str
    source: str        # adapter id, e.g. 'funs.me' or 'upload'
    identity: str      # canonical URL or 'sha256:<file hash>'
    added_url: str | None = None


@dataclass(frozen=True, slots=True)
class Section:
    """One chapter (or file section). ``ordinal`` is reading order 1..n; ``number`` is the
    source's own chapter number when it has one (gaps live there); ``label`` is display."""
    id: str
    work_id: str
    ordinal: int
    created_at: str
    number: int | None = None
    label: str | None = None
    title: str | None = None
    title_translated: str | None = None
    source_ref: str | None = None
    removed_at: str | None = None


@dataclass(frozen=True, slots=True)
class StageRecord:
    """The current output of one stage for one section, with the hashes staleness needs."""
    section_id: str
    stage: Stage
    state: StageState
    input_hash: str
    config_hash: str
    updated_at: str
    output_hash: str | None = None
    output_key: str | None = None      # where the output lives (storage key)
    detail: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class Render:
    """Audio for one section with one voice preset."""
    section_id: str
    preset_hash: str
    input_hash: str
    alignment: Alignment
    created_at: str
    audio_key: str | None = None   # None only for legacy rows marked audio_ready without a file
    duration_s: float | None = None
    bytes: int | None = None


@dataclass(frozen=True, slots=True)
class ReplacementRule:
    """A find/replace rule, shared by all users. ``stage`` is TRANSLATE (applied to the
    source text) or SPEECH_PREP (applied to English before TTS). ``work_id`` None = global."""
    id: str
    stage: Stage
    find_text: str
    replace_text: str
    created_at: str
    updated_at: str
    work_id: str | None = None
    created_by: str | None = None

    @property
    def is_global(self) -> bool:
        return self.work_id is None


@dataclass(frozen=True, slots=True)
class StopPoint:
    """Translation stops at a paragraph that starts with ``text``. ``work_id`` None = in every work."""
    id: str
    text: str
    created_at: str
    updated_at: str
    work_id: str | None = None
    created_by: str | None = None
