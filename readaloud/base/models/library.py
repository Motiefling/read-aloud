"""Per-user state. The core only ever sees a user id; where it comes from is the
identity adapter's business."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class User:
    id: str
    created_at: str
    display_name: str | None = None


@dataclass(frozen=True, slots=True)
class LibraryEntry:
    id: str
    user_id: str
    work_id: str
    added_at: str
    preset_hash: str | None = None   # None = the user's default voice
    tags: tuple[str, ...] = ()
    removed_at: str | None = None    # taken out of the library (hidden, kept)


@dataclass(frozen=True, slots=True)
class Progress:
    """One resume point per library entry. The entry's speed overrides the user's
    default ``playback_speed`` setting (decision 9)."""
    entry_id: str
    section_id: str
    updated_at: str
    position_s: float = 0.0
    speed: float = 2.0
    block_id: str | None = None


@dataclass(frozen=True, slots=True)
class Note:
    id: str
    work_id: str
    author_id: str
    created_at: str
    updated_at: str
    section_id: str | None = None   # None = book note
    block_id: str | None = None
    title: str = ""
    body: str = ""
    shared: bool = False
