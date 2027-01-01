"""/api/novels/{id}/chapters and playback: the old routes, on the repository."""

from __future__ import annotations

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import FileResponse

from .....adapters.persistence.sqlite.compat_store import CompatWorkState
from .....base.models import Progress
from .....base.vocab import Stage
from ...ahead import listened, rest_first
from ...narration import narrate_source_again
from ...skipped import ask
from .common import (chapter_rows, deps, enqueue_render, enqueue_translate, ensure_queued, section_status,
                     user_id)
from .schemas import ChapterResponse, PlaybackStateResponse, PlaybackStateUpdate, RenameRequest

router = APIRouter()


@router.get("/{novel_id}/chapters", response_model=list[ChapterResponse])
def list_chapters(novel_id: str, http: Request):
    with deps(http).store.reading() as s:
        return chapter_rows(s, novel_id, preset=s.library.narration(user_id(http), novel_id))


@router.get("/{novel_id}/chapters/{chapter_num}", response_model=ChapterResponse)
def get_chapter(novel_id: str, chapter_num: int, http: Request):
    with deps(http).store.reading() as s:
        rows = chapter_rows(s, novel_id, chapter_num, s.library.narration(user_id(http), novel_id))
    if not rows:
        raise HTTPException(404, "Chapter not found")
    return rows[0]


@router.patch("/{novel_id}/chapters/{chapter_num}")
def rename_chapter(novel_id: str, chapter_num: int, request: RenameRequest, http: Request):
    with deps(http).store.session() as s:
        sec = s.works.section_by_number(novel_id, chapter_num)
        if sec is None:
            raise HTTPException(404, "Chapter not found")
        s.works.set_translated_title(sec.id, request.title)
    return {"status": "updated"}


@router.delete("/{novel_id}/chapters/{chapter_num}")
def delete_chapter(novel_id: str, chapter_num: int, http: Request):
    """Delete a chapter, its audio and its text files. Listened marks and notes stay on the
    (removed) section, and processed_chapters isn't decremented (phase 0 bug 3, kept)."""
    d = deps(http)
    with d.store.session() as s:
        sec = s.works.section_by_number(novel_id, chapter_num)
        if sec is None:
            raise HTTPException(404, "Chapter not found")
        audio_keys = [r.audio_key for r in s.works.renders(sec.id) if r.audio_key]
        text_keys = [r.output_key for r in (s.works.stage_record(sec.id, Stage.NORMALIZE),
                                             s.works.stage_record(sec.id, Stage.TRANSLATE)) if r and r.output_key]
        s.works.remove_section(sec.id, d.now())
        st = s.compat.state(novel_id)
        s.compat.save_state(CompatWorkState(novel_id, st.total_chapters - 1, st.processed_chapters, st.queue_activity))
    for key in audio_keys + text_keys:
        d.files.delete(key)
    return {"status": "deleted"}


def _requeue(s, d, uid: str, novel_id: str, now: str) -> None:
    known = s.library.entry(uid, novel_id)
    rest_first(s, d, uid, novel_id, now)
    if known is None:                    # one chapter is no reason to put the book on their shelf; only that chapter is made
        s.library.remove_entry(uid, novel_id, now)
    if ensure_queued(s, d, novel_id, now) is not None:
        s.works.touch_work(novel_id, now)


def _narrated_as_it_is(s, d, uid: str, novel_id: str, section, now: str) -> bool:
    """True once a chapter that needs no translation is queued again. False: it needs one."""
    work = s.works.get_work(novel_id)
    if work.needs_translation:
        return False
    if not narrate_source_again(s, d, work, section, now, asked=True):
        raise HTTPException(400, "This chapter's text can't be narrated. Check the word fixes for this book.")
    _requeue(s, d, uid, novel_id, now)
    d.wake()
    return True


@router.post("/{novel_id}/chapters/{chapter_num}/retry")
def retry_chapter(novel_id: str, chapter_num: int, http: Request):
    """Re-run translate + TTS for one chapter: a translate job, and the novel queued."""
    d = deps(http)
    now = d.now()
    with d.store.session() as s:
        sec = s.works.section_by_number(novel_id, chapter_num)
        if sec is None:
            raise HTTPException(404, "Chapter not found")
        status = section_status(s, sec.id)
        if status not in ("error", "scraped", "audio_ready", "translated"):
            raise HTTPException(400, f"Chapter is {status}, not retryable")
        if _narrated_as_it_is(s, d, user_id(http), novel_id, sec, now):
            return {"status": "queued"}
        zh = s.works.stage_record(sec.id, Stage.NORMALIZE)
        if zh is None and sec.source_ref and status == "error":      # a skipped one (D49) that the site didn't give
            ask(s, sec, now, asked=True)
            _requeue(s, d, user_id(http), novel_id, now)
            d.acquire_wake()
            return {"status": "queued"}
        if zh is None or not zh.output_key or not d.files.exists(zh.output_key):
            raise HTTPException(400, "Chapter has no Chinese text file to process")
        enqueue_translate(s, sec.id, now, asked=True)
        _requeue(s, d, user_id(http), novel_id, now)
    d.wake()
    return {"status": "queued"}


@router.post("/{novel_id}/chapters/{chapter_num}/reprocess-tts")
def reprocess_chapter_tts(novel_id: str, chapter_num: int, http: Request):
    """Re-run only TTS for one chapter, reusing its English text."""
    d = deps(http)
    now = d.now()
    with d.store.session() as s:
        sec = s.works.section_by_number(novel_id, chapter_num)
        if sec is None:
            raise HTTPException(404, "Chapter not found")
        status = section_status(s, sec.id)
        if status not in ("audio_ready", "translated", "error"):
            raise HTTPException(400, f"Chapter is {status}, cannot re-TTS")
        if _narrated_as_it_is(s, d, user_id(http), novel_id, sec, now):
            return {"status": "queued"}
        en = s.works.stage_record(sec.id, Stage.TRANSLATE)
        if en is None or not en.output_key or not d.files.exists(en.output_key):
            raise HTTPException(400, "No English text on disk for this chapter; use the regular "
                                     "Re-process to re-translate.")
        enqueue_render(s, d, sec.id, now, asked=True)
        _requeue(s, d, user_id(http), novel_id, now)
    d.wake()
    return {"status": "queued"}


@router.get("/{novel_id}/chapters/{chapter_num}/audio")
def stream_chapter_audio(novel_id: str, chapter_num: int, http: Request):
    d = deps(http)
    with d.store.reading() as s:
        sec = s.works.section_by_number(novel_id, chapter_num)
        render = s.works.latest_render(sec.id, s.library.narration(user_id(http), novel_id)) if sec else None
    if sec is None:
        raise HTTPException(404, "Chapter not found")
    if render is None or not render.audio_key:
        raise HTTPException(404, "Audio not yet generated for this chapter")
    path = d.files.local_path(render.audio_key)
    if path is None or not path.exists():
        raise HTTPException(404, "Audio file not found on disk")
    return FileResponse(str(path), media_type="audio/mpeg", filename=f"chapter_{chapter_num:04d}.mp3",
                        headers={"Accept-Ranges": "bytes"})


@router.get("/{novel_id}/playback", response_model=PlaybackStateResponse)
def get_playback_state(novel_id: str, http: Request):
    with deps(http).store.reading() as s:
        view = s.library.progress(user_id(http), novel_id)
    if view is None:
        return PlaybackStateResponse(novel_id=novel_id, chapter_number=1, position_seconds=0, playback_speed=2.0)
    p = view.progress
    return {"novel_id": novel_id, "chapter_number": view.number, "position_seconds": p.position_s,
            "playback_speed": p.speed, "updated_at": p.updated_at}


@router.put("/{novel_id}/playback")
def save_playback_state(novel_id: str, state: PlaybackStateUpdate, http: Request):
    """Save the caller's position. A chapter or novel that doesn't exist is ignored (phase 0
    bug 12, fixed: nothing dangling is stored)."""
    d = deps(http)
    now = d.now()
    due = False
    with d.store.session() as s:
        sec = s.works.section_by_number(novel_id, state.chapter_number) if s.works.get_work(novel_id) else None
        if sec is not None:
            s.library.save_progress(user_id(http), novel_id, Progress(
                entry_id="", section_id=sec.id, position_s=state.position_seconds, speed=state.playback_speed,
                updated_at=now), now)
            due = listened(s, d, user_id(http), novel_id, now)
    if due:
        d.wake()
    return {"status": "saved"}
