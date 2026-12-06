from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field


# ===================== Request Schemas =====================

class NovelRequest(BaseModel):
    """Request to process a new novel."""
    url: str
    title: str | None = None
    max_chapters: int | None = None  # None = download all
    start_chapter_url: str | None = None  # Override: start scraping from this chapter URL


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


