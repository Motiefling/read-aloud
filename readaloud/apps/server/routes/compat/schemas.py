"""Request and response schemas of the old API, copied unchanged from ``app/models.py``,
``app/api/replacements.py`` and ``app/api/internal.py``, so the compatibility layer returns
byte-identical JSON without importing the old routes."""

from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field


class NovelRequest(BaseModel):
    """Request to process a new novel."""
    url: str
    title: str | None = None
    share: bool = False              # show it to everybody, if its kind of book starts out private
    max_chapters: int | None = None  # None = download all
    start_chapter_url: str | None = None  # Override: start scraping from this chapter URL
    start_number: int | None = Field(None, ge=1, le=1_000_000)   # begin at this chapter; list the ones before it, unfetched


class AddChaptersRequest(BaseModel):
    """Request to add more chapters to an existing novel."""
    max_chapters: int | None = None  # None = download all remaining
    start_url: str | None = None  # Override: start scraping from this URL instead of last chapter


class RenameRequest(BaseModel):
    """Rename a novel or chapter."""
    title: str


class PlaybackStateUpdate(BaseModel):
    """Update playback position for a novel."""
    chapter_number: int
    position_seconds: float
    playback_speed: float = 2.0


class NoteWrite(BaseModel):
    """Create or replace a note. A missing chapter number makes it a book note."""
    chapter_number: int | None = Field(default=None, ge=1)
    title: str = Field(default="", max_length=100)
    body: str = Field(default="", max_length=20000)
    shared: bool = False


class NoteResponse(BaseModel):
    id: str
    novel_id: str
    chapter_number: int | None = None
    title: str = ""
    body: str = ""
    shared: bool = False
    mine: bool = True
    author: str | None = None
    created_at: datetime | None = None
    updated_at: datetime | None = None


class TagsUpdate(BaseModel):
    """Replace the tags on a novel."""
    tags: list[str]


class UserSettingUpdate(BaseModel):
    """Set one per-user setting."""
    value: Any


class UserMigrationRequest(BaseModel):
    """Per-user state a browser previously kept in localStorage."""
    settings: dict[str, Any] = {}
    listened: dict[str, list[int]] = {}
    playback: dict[str, PlaybackStateUpdate] = {}


class QueueReorderRequest(BaseModel):
    """Reorder the processing queue."""
    novel_ids: list[str]  # Ordered list of novel IDs (first = highest priority)


# ===================== Response Schemas =====================

class NovelResponse(BaseModel):
    id: str
    title: str
    source_url: str
    cover_image_path: str | None = None
    total_chapters: int = 0
    processed_chapters: int = 0
    status: str = "pending"
    queue_position: int | None = None
    queue_status: str | None = None
    tags: list[str] = []
    created_at: datetime | None = None
    updated_at: datetime | None = None


class ChapterResponse(BaseModel):
    id: str
    novel_id: str
    chapter_number: int
    title: str | None = None
    title_english: str | None = None
    status: str = "pending"
    audio_duration_seconds: float | None = None
    audio_file_size_bytes: int | None = None
    translation_stale: bool = False
    audio_stale: bool = False


class JobResponse(BaseModel):
    id: str
    novel_id: str
    job_type: str
    status: str = "queued"
    progress_percent: float = 0
    current_step: str | None = None
    error_message: str | None = None
    created_at: datetime | None = None
    updated_at: datetime | None = None


class PlaybackStateResponse(BaseModel):
    novel_id: str
    chapter_number: int
    position_seconds: float = 0
    playback_speed: float = 2.0
    updated_at: datetime | None = None


class QueueItemResponse(BaseModel):
    novel_id: str
    title: str
    queue_position: int
    queue_status: str
    total_chapters: int = 0
    processed_chapters: int = 0
    scraped_chapters: int = 0


class ReplacementCreate(BaseModel):
    find_text: str = Field(..., min_length=1)
    replace_text: str = ""
    is_global: bool = False


class ReplacementUpdate(BaseModel):
    find_text: str | None = Field(default=None, min_length=1)
    replace_text: str | None = None
    is_global: bool | None = None


class ReplacementResponse(BaseModel):
    id: str
    novel_id: str | None
    is_global: bool
    find_text: str
    replace_text: str


class NovelTitleUpdate(BaseModel):
    title: str


class ChapterTranslatedUpdate(BaseModel):
    title_english: str | None = None
    pre_replacements_hash: str | None = None


class ChapterAudioReadyUpdate(BaseModel):
    audio_path: str
    duration_seconds: float
    file_size_bytes: int
    post_replacements_hash: str | None = None


class JobUpdate(BaseModel):
    status: str | None = None
    current_step: str | None = None
    progress_percent: float | None = None
    error_message: str | None = None
