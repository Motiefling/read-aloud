"""Response and request models of /api/v2 (they are what the OpenAPI docs show).

Field names are the new vocabulary: a *work* (a novel, later a book file) has *sections*
(chapters); each section goes through *stages* and gets *renders* (audio for one voice preset).
A user's *library* holds *entries* (one per work they follow) with their progress.
"""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field

STATUSES = ("pending | scraped | translated | audio_ready | error (the compat API's computed chapter status, "
            "core/legacy/status.py; see docs/api/v2.md)")


class SourceOut(BaseModel):
    source: str = Field(description="the site, e.g. funs.me")
    url: str = Field(description="the work's canonical address on that site")
    page_url: str | None = Field(None, description="where to open it: the address as it was added; null for a file")


class WorkSummary(BaseModel):
    id: str
    title: str
    original_title: str | None = None
    author: str | None = None
    kind: str = Field(description="web_serial, ao3, or upload_epub, upload_mobi, ... for a file")
    source_lang: str
    target_lang: str
    acquire_state: str = Field(description="pending | running | done | failed: fetching chapters from the source")
    sections: int = Field(description="live sections (chapters)")
    status_counts: dict[str, int] = Field(description=f"sections per status: {STATUSES}. Pending ones that somebody asked for are counted as fetching")
    in_queue: bool
    visibility: str = Field(description="catalog: everyone can browse it; private: only whoever added it")
    added_by_me: bool = Field(description="the caller added this work (and so may change its visibility)")
    cover_url: str | None = Field(None, description="the picture from the source; null: it has none")


class AddToLibraryIn(BaseModel):
    work_id: str | None = Field(None, description="a work from the catalog")
    url: str | None = Field(None, description="or its source address: a work already in the catalog is just added "
                                              "to your library (no fetching, no GPU work)")


class VisibilityIn(BaseModel):
    visibility: str = Field(pattern="^(catalog|private)$")


class SkippedOut(BaseModel):
    """Chapters before the one somebody started at: listed from the site, never fetched, and not asked for (D49)."""
    count: int
    hidden: bool = Field(description="the caller doesn't want to see them in the chapter list")


class SkippedIn(BaseModel):
    chapters: str | None = Field(None, description="which to get: `1-25, 40`; null: all of them")
    section_id: str | None = Field(None, description="only this one, whatever `chapters` says")


class PlaceOut(BaseModel):
    offset: int = Field(description="for /works/{work_id}/sections")


class ChapterNameOut(BaseModel):
    number: int
    shown_number: int | None = Field(None, description="the number to show, as the book's titles count")
    numbered: bool = Field(description="false: it has no number of its own (a notice, a prologue), and shown_number is that of the chapter before it")
    ordinal: int
    title: str | None = None
    title_translated: str | None = None


class SkippedAskedOut(SkippedOut):
    asked: int = Field(description="how many were put in the queue now")


class RemovableOut(BaseModel):
    """A section the caller removed, or may want to."""
    section_id: str
    number: int | None = None
    shown_number: int | None = Field(None, description="the number to show, as the book's titles count")
    numbered: bool = Field(description="false: it has no number of its own, and shown_number is that of the chapter before it")
    ordinal: int
    title: str | None = None
    title_translated: str | None = None
    chars: int | None = Field(None, description="how long it is in the original, if known")
    duration_s: float | None = Field(None, description="how long it is read aloud, if known")


class RemovedOut(BaseModel):
    removed: list[RemovableOut] = Field(description="what the caller took out of their copy of the work, in reading order")
    suggested: list[RemovableOut] = Field(description="what is probably an author's note and no chapter, and the caller hasn't decided about")


class RemovedIn(BaseModel):
    remove: list[str] = Field(default=[], max_length=10_000, description="section ids")
    keep: list[str] = Field(default=[], max_length=10_000, description="section ids: put back, or not suggested again")


class HideSkippedIn(BaseModel):
    hidden: bool


class WorkDetail(WorkSummary):
    last_number: int | None = Field(None, description="shown_number of the last chapter")
    skipped: SkippedOut
    start: int = Field(description="the ordinal the book starts at for somebody who hasn't begun: after the skipped chapters")
    sources: list[SourceOut]
    catalog_tags: list[str] = Field(description="of the work, the same for everybody")
    problem: str | None = Field(None, description="why its site doesn't give it (yet), in words for people; null: nothing of the kind")
    reading: ReadingOut | None = Field(None, description="a scan whose pages are being read now")
    entry: LibraryEntryOut | None = Field(None, description="the caller's library entry, if it is on their shelf")
    queue_position: int | None = None
    queue_paused: bool | None = None
    created_at: str
    updated_at: str


class StageOut(BaseModel):
    state: str = Field(description="done | failed | skipped")
    updated_at: str
    detail: dict = Field(default_factory=dict)


class RenderOut(BaseModel):
    preset_hash: str = Field(description="which voice preset the audio was made with")
    duration_s: float | None = None
    bytes: int | None = None
    alignment: str = Field(description="full: a sentence timing file exists; none: legacy audio without one")
    created_at: str
    audio_url: str | None = Field(None, description="the MP3 as stored")
    seekable_url: str | None = Field(None, description="the same sound as an MP4: use this to play, since seeking in a long MP3 lands seconds off")
    alignment_url: str | None = None


class SectionOut(BaseModel):
    id: str
    work_id: str
    ordinal: int = Field(description="reading order, 1..n")
    number: int | None = Field(None, description="what notes, read marks and routes call it: counted as the chapters arrived (may have gaps)")
    shown_number: int | None = Field(None, description="the number to show, as the book's titles count")
    numbered: bool = Field(description="false: it has no number of its own (a notice, a prologue), and shown_number is that of the chapter before it")
    label: str | None = None
    title: str | None = None
    title_translated: str | None = None
    source_url: str | None = None
    status: str = Field(description=f"computed from the stages, never stored: {STATUSES}")
    skipped: bool = Field(description="listed from the site, but never fetched and not asked for")
    removed: bool = Field(False, description="the caller took it out of their copy of the work (/works/{work_id}/removed): it is in no list")
    stages: dict[str, StageOut] = Field(description="acquire, normalize, translate, speech_prep, validate")
    render: RenderOut | None = Field(None, description="its audio in the narration the caller hears, if there is any")


class JobOut(BaseModel):
    stage: str
    state: str = Field(description="pending | leased")
    attempts: int
    last_error: str | None = None


class SectionDetail(SectionOut):
    active_jobs: list[JobOut]


class SectionPage(BaseModel):
    work_id: str
    total: int
    offset: int
    limit: int
    sections: list[SectionOut]


class SentenceOut(BaseModel):
    text: str
    start_s: float | None = None
    end_s: float | None = None


class ParagraphOut(BaseModel):
    block_id: str
    sentences: list[SentenceOut]


class LeftOutOut(BaseModel):
    """What wasn't translated, because a stop point says an author's note begins there (D50)."""
    stop: str = Field(description="the stop point's text")
    lang: str
    paragraphs: list[str] = Field(description="the original text from there to the end")


class StopPointIn(BaseModel):
    text: str = Field(max_length=200, description="what a paragraph has to start with")
    work_id: str | None = Field(None, description="null: in every work")


class StopPointPatch(BaseModel):
    text: str | None = Field(None, max_length=200)
    every_work: bool = Field(False, description="true: from now on in every work")


class StopPointOut(BaseModel):
    id: str
    work_id: str | None
    text: str


class SectionText(BaseModel):
    section_id: str
    lang: str
    timed: bool = Field(description="false: narrated without sentence times (old audio), or the text changed since")
    narrated_at: str | None = Field(None, description="when the caller's version was made (its render's created_at)")
    narrating: bool = Field(description="the section is waiting to be narrated, or narrated again")
    paragraphs: list[ParagraphOut]
    left_out: LeftOutOut | None = None


class EditableOut(BaseModel):
    block_id: str
    text: str
    original: str | None = Field(None, description="what it was, if somebody corrected it")


class ParagraphsOut(BaseModel):
    section_id: str
    lang: str
    may_be_empty: bool = Field(description="whether a paragraph can be left out (not in a translation)")
    paragraphs: list[EditableOut]


class CorrectionIn(BaseModel):
    block_id: str
    was: str = Field(description="the paragraph as the caller saw it")
    text: str = Field(max_length=20_000)


class CorrectionsIn(BaseModel):
    changes: list[CorrectionIn] = Field(min_length=1, max_length=5000)


class CorrectedOut(BaseModel):
    changed: int = Field(description="paragraphs; 0: nothing was different, and nothing is narrated")


class ProgressOut(BaseModel):
    section_id: str
    number: int | None = None
    shown_number: int | None = Field(None, description="the number to show, as the book's titles count")
    numbered: bool = Field(description="false: it has no number of its own (a notice, a prologue), and shown_number is that of the chapter before it")
    position_s: float
    speed: float
    block_id: str | None = None
    updated_at: str


class ProgressIn(BaseModel):
    section_id: str
    position_s: float = Field(ge=0)
    speed: float | None = Field(None, gt=0, le=5, description="playback speed for this work; omitted keeps the current one")
    block_id: str | None = Field(None, description="the paragraph being heard (read-along)")


class GuessOut(BaseModel):
    source: str = Field(description="the word in simplified Chinese, as far as the chapters show where it ends")
    times: int
    chapters: int
    context: str = Field(description="the Chinese around it at one place")
    english: str = Field(description="what the model wrote there")


class GuessesOut(BaseModel):
    work_id: str
    total: int
    guesses: list[GuessOut]


class GuessIn(BaseModel):
    source: str = Field(min_length=1)
    hidden: bool


class TagsIn(BaseModel):
    tags: list[str] = Field(description="replaces the entry's tags; trimmed, lowercased, without repeats")


class ListenedThroughIn(BaseModel):
    ordinal: int = Field(ge=1, description="mark every section up to and including this one (reading order)")


class ListenedThroughOut(BaseModel):
    marked: int = Field(description="how many sections weren't marked before")


class BookmarkOut(BaseModel):
    site: str = Field(description="e.g. example.com")
    url: str = Field(description="where to open it: the address as it was added")
    supported: bool = Field(description="the site can be read by now, so a retry would put the book in the queue")


class BookmarkIn(BaseModel):
    url: str = Field(max_length=2000)
    title: str | None = Field(None, max_length=300)


class BookmarkedOut(BaseModel):
    work_id: str
    known: bool = Field(description="the link was kept before")


class TryAgainIn(BaseModel):
    work_ids: list[str] = Field(min_length=1, max_length=1000)


class TriedOut(BaseModel):
    queued: list[str]
    unsupported: list[str] = Field(description="their site still can't be read; nothing changed")


class LibraryEntryOut(BaseModel):
    work_id: str
    title: str
    original_title: str | None = None
    source_lang: str
    kind: str
    acquire_state: str
    visibility: str
    cover_url: str | None = None
    added_at: str
    tags: list[str] = Field(description="the caller's own; nobody else sees them")
    catalog_tags: list[str] = Field(description="of the work, the same for everybody")
    bookmark: BookmarkOut | None = Field(None, description="only a link so far: nothing was fetched from its site")
    preset_hash: str | None = Field(None, description="the narration the user hears; null: the work has only one")
    progress: ProgressOut | None = None
    sections: int
    last_number: int | None = Field(None, description="shown_number of the last chapter")
    status_counts: dict[str, int]
    problem: str | None = Field(None, description="as in /works/{id}")


class NarrationIn(BaseModel):
    id: str | None = None


class NarrationOut(BaseModel):
    id: str = Field(description="the voice preset's hash, a render's preset_hash")
    voice: str = Field(description="a voice id, as in /api/settings/voices")
    name: str
    earlier: bool = Field(description="narrated by an earlier version of this voice, which has been changed since")
    ready: int = Field(description="chapters narrated")
    waiting: int = Field(description="chapters in the queue for it")
    missing: int = Field(description="chapters whose text is ready, that it doesn't have and isn't getting")
    missing_s: int | None = Field(None, description="about how many seconds of audio that is")
    heard: bool = Field(description="the one the caller hears")
    in_use: bool = Field(description="somebody has the work on their shelf and hears this one; new chapters get it")


class NarrationsOut(BaseModel):
    narrations: list[NarrationOut]
    yours: NarrationOut = Field(description="the one in the caller's own voice, whether it exists or not")


class AheadOut(BaseModel):
    keep: int | None = Field(description="chapters kept ready ahead of the caller; null: the whole work is made")
    paused: bool
    place: int = Field(description="the ordinal of the section the caller is in; 0 before the start")
    ready: int = Field(description="chapters after that with audio, in the version the caller hears")


class DueOut(BaseModel):
    paused: bool = Field(description="nothing is made: the caller paused it and nobody else is listening")
    to_do: int = Field(description="chapters that will be made now")
    soon: int = Field(description="those of them that are the next chapters of a listener, which go before the rest of whole works")
    for_others: bool = Field(description="it is made for somebody else only")
    ahead: AheadOut | None = Field(description="the caller's own choice; null: they made none")


class AheadChoicesOut(DueOut):
    in_queue: bool
    choices: list[int]
    usual: int


class AheadIn(BaseModel):
    chapters: int | Literal["whole", "none"] | None = Field(None, description="how many to keep ready; `none` pauses; null: as the "
                                                            "caller chose before, or what is usual")


class QueueItemOut(DueOut):
    work_id: str
    title: str
    original_title: str | None = None
    source_lang: str
    cover_url: str | None = None
    kind: str
    acquire_state: str
    reading: ReadingOut | None = Field(None, description="a scan whose pages are being read now")
    problem: str | None = Field(None, description="as in /works/{id}")
    position: int
    sections: int
    status_counts: dict[str, int]


class WorkerOut(BaseModel):
    state: str = Field(description="working | idle | paused | offline (no report lately) | unknown (no report since "
                                   "the server started)")
    reason: str = Field("", description="why it is paused, in the worker's words")
    last_seen_s: int | None = Field(None, description="seconds since its last report")


class SiteOut(BaseModel):
    site: str = Field(description="the site's address, e.g. funs.me")
    aliases: list[str] = Field(description="other addresses of the same site")
    starts_private: bool = Field(description="only whoever adds a book from there sees it, until they share it")


class UploadsOut(BaseModel):
    extensions: list[str] = Field(description="of the files that can be read, e.g. .epub")
    max_mb: int


class ChapterInFile(BaseModel):
    number: int = Field(description="to ask for it in `chapters`")
    title: str | None = None
    characters: int


class FileContents(BaseModel):
    title: str
    pages: int | None = Field(None, description="how many it has, counted from its first; null: this kind of file has none")
    chapters: list[ChapterInFile] = Field(description="empty for a scan: only its pages can be chosen")
    scan: bool = Field(description="pictures of pages: their text is recognized after adding it, which takes seconds a page")


class UploadedOut(BaseModel):
    work_id: str
    known: bool = Field(description="the book was there already and only went on the shelf")
    scan_pages: int | None = Field(None, description="only for a scan. Its chapters come once this many pages are read (`reading` of the work)")


class ReadingOut(BaseModel):
    done: int
    of: int = Field(description="0: it hasn't begun")


class ApiIndex(BaseModel):
    version: str
    user: str
    resources: dict[str, str]
    unfinished: list[str]


WorkDetail.model_rebuild()          # LibraryEntryOut and ReadingOut come after them
QueueItemOut.model_rebuild()
