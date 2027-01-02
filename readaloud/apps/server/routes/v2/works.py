"""/api/v2 works, sections and renders (read only). Content is shared, within the catalog model
(D12): a caller sees catalog works and their own private ones; anything else answers 404, as if
it didn't exist (``core.catalog.can_see``)."""

from __future__ import annotations

import json
from urllib.parse import quote

from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import FileResponse, JSONResponse

from .....base.vocab import Stage
from .....core.catalog import can_see
from .....core.sources.identity import without_owner
from ...bookmarks import bookmark
from ...skipped import state as skipped_state
from ..pictures import PICTURES
from .entries import cover_url, entry_out, reading_out
from .schemas import (JobOut, RenderOut, SectionDetail, SectionOut, SectionPage, SourceOut, StageOut, WorkDetail,
                      WorkSummary)

router = APIRouter()
STAGES = (Stage.ACQUIRE, Stage.NORMALIZE, Stage.TRANSLATE, Stage.SPEECH_PREP, Stage.VALIDATE)


def deps(request: Request):
    return request.app.state.deps


def user(http: Request) -> str:
    return deps(http).identity.user_for(http.headers)


def work_summary(work, counts, queued: bool, uid: str) -> dict:
    return {"id": work.id, "title": work.title, "original_title": work.original_title, "author": work.author,
            "kind": work.kind.value, "source_lang": work.source_lang, "target_lang": work.target_lang,
            "acquire_state": work.acquire_state.value, "sections": sum(counts.values()),
            "status_counts": dict(counts), "in_queue": queued, "visibility": work.visibility.value,
            "added_by_me": work.added_by == uid, "cover_url": cover_url(work)}


def render_out(section_id: str, r) -> dict | None:
    if r is None:
        return None
    # The file of a chapter narrated again has the same name, so a browser could mix its parts with those of the old one.
    which = f"narration={quote(r.preset_hash)}&v={quote(r.created_at)}"
    return {"preset_hash": r.preset_hash, "duration_s": r.duration_s, "bytes": r.bytes, "alignment": r.alignment.value,
            "created_at": r.created_at,
            "audio_url": f"/api/v2/sections/{section_id}/audio?{which}" if r.audio_key else None,
            "seekable_url": f"/api/v2/sections/{section_id}/audio.mp4?{which}" if (r.audio_key or "").endswith(".mp3") else None,
            "alignment_url": f"/api/v2/sections/{section_id}/alignment?narration={quote(r.preset_hash)}" if r.alignment.value == "full" else None}


def section_out(sec, status: str, records: dict, render, skipped: bool, numbering, removed: bool = False) -> dict:
    stages = {}
    for st in STAGES:
        rec = records.get((sec.id, st))
        if rec is not None:
            stages[st.value] = {"state": rec.state.value, "updated_at": rec.updated_at, "detail": rec.detail or {}}
    return {"id": sec.id, "work_id": sec.work_id, "ordinal": sec.ordinal, "number": sec.number, **numbering.out(sec.number), "label": sec.label,
            "title": sec.title, "title_translated": sec.title_translated, "source_url": sec.source_ref,
            "status": status, "skipped": skipped, "removed": removed, "stages": stages, "render": render_out(sec.id, render)}


def source_out(x) -> SourceOut:
    web = x.identity if x.identity.startswith("https://") else None      # a file's identity is no address
    return SourceOut(source=x.source, url=without_owner(x.identity), page_url=x.added_url or web)


def visible_work(s, work_id: str, uid: str):
    work = s.works.get_work(work_id)
    if work is None or not can_see(work, uid):
        raise HTTPException(404, "work not found")
    return work


@router.get("/works", response_model=list[WorkSummary], summary="Every work the caller can see",
            description="Catalog works plus the caller's own private ones. For search and filters use /catalog.")
def list_works(http: Request):
    uid = user(http)
    with deps(http).store.reading() as s:
        works = [w for w in s.works.list_works() if can_see(w, uid)]
        counts = s.works.status_counts([w.id for w in works], fetching=True)
        queued = {e.work_id for e in s.queue.entries()}
        return [work_summary(w, counts.get(w.id, {}), w.id in queued, uid) for w in works]


@router.get("/works/{work_id}", response_model=WorkDetail, summary="One work, with its sources and queue state")
def get_work(work_id: str, http: Request):
    uid = user(http)
    with deps(http).store.reading() as s:
        work = visible_work(s, work_id, uid)
        q = s.queue.entry(work_id)
        counts = s.works.status_counts([work_id], {work_id: s.library.narration(uid, work_id)}, fetching=True, user_id=uid).get(work_id, {})
        entry = s.library.entry(uid, work_id)
        numbering = s.works.numbering([work_id])[work_id]
        out = work_summary(work, counts, q is not None, uid)
        catalog_tags = s.works.tags(work_id).get(work_id, [])
        out.update(catalog_tags=catalog_tags, entry=entry_out(entry, work, s.library.progress(uid, work_id), counts, numbering, bookmark(s, deps(http), work_id), catalog_tags,
                                                               s.acquire.problem(work_id))
                   if entry is not None and entry.removed_at is None else None,
                   sources=[source_out(x) for x in s.works.sources(work_id)],
                   reading=reading_out(deps(http), work_id), problem=s.acquire.problem(work_id),
                   queue_position=q.position if q else None, queue_paused=q.paused if q else None,
                   skipped=skipped_state(s, uid, work_id), start=s.works.before_the_start(work_id) + 1,
                   last_number=numbering.last,
                   created_at=work.created_at, updated_at=work.updated_at)
        return out


@router.get("/works/{work_id}/cover", summary="The cover picture from the source, if it has one",
            responses={200: {"content": {t: {} for t in PICTURES.values()}}})
def get_cover(work_id: str, http: Request):
    d = deps(http)
    with d.store.reading() as s:
        key = visible_work(s, work_id, user(http)).cover_key
    path = d.files.local_path(key) if key else None
    if path is None or not path.exists():
        raise HTTPException(404, "no cover for this work")
    return FileResponse(str(path), media_type=PICTURES.get(path.suffix.lower(), "image/jpeg"),
                        headers={"Cache-Control": "private, max-age=86400"})


@router.get("/works/{work_id}/sections", response_model=SectionPage,
            summary="A work's sections in reading order, with stage states and their audio in the version the caller hears",
            description="Without the ones the caller removed from their copy of the work (/removed).")
def list_sections(work_id: str, http: Request, offset: int = Query(0, ge=0), limit: int = Query(200, ge=1, le=1000),
                  skipped: bool = Query(True, description="false: without the chapters that were listed but never fetched")):
    with deps(http).store.reading() as s:
        uid = user(http)
        visible_work(s, work_id, uid)
        narration = s.library.narration(uid, work_id)
        total, page = s.works.sections_page(work_id, offset, limit, with_skipped=skipped, user_id=uid)
        ids = [x.id for x in page]                      # only this page: a book can have thousands
        statuses = s.works.statuses(section_ids=ids, preset=narration)
        records = s.works.stage_records(ids)
        renders = s.works.latest_renders(ids, narration)
        left_out = s.works.skipped_among(ids) if skipped else set()
        numbering = s.works.numbering([work_id])[work_id]
        return {"work_id": work_id, "total": total, "offset": offset, "limit": limit,
                "sections": [section_out(x, statuses.get(x.id, "pending"), records, renders.get(x.id), x.id in left_out, numbering) for x in page]}


def section_or_404(s, section_id: str, uid: str):
    sec = s.works.section(section_id)
    work = s.works.get_work(sec.work_id) if sec is not None else None
    if sec is None or sec.removed_at is not None or work is None or not can_see(work, uid):
        raise HTTPException(404, "section not found")
    return sec


@router.get("/sections/{section_id}", response_model=SectionDetail, summary="One section, with its active jobs")
def get_section(section_id: str, http: Request):
    with deps(http).store.reading() as s:
        sec = section_or_404(s, section_id, user(http))
        narration = s.library.narration(user(http), sec.work_id)
        records = {(section_id, st): r for st in STAGES if (r := s.works.stage_record(section_id, st)) is not None}
        out = section_out(sec, s.works.statuses(section_id=section_id, preset=narration).get(section_id, "pending"), records,
                          s.works.latest_render(section_id, narration), section_id in s.works.skipped_among([section_id]),
                          s.works.numbering([sec.work_id])[sec.work_id],
                          s.library.section_choices(user(http), sec.work_id).get(section_id, False))
        out["active_jobs"] = [JobOut(stage=j.stage.value, state=j.state.value, attempts=j.attempts,
                                     last_error=j.last_error) for j in s.queue.active_jobs(section_id)]
        return out


@router.get("/sections/{section_id}/render", response_model=RenderOut, summary="The section's audio in the version the caller hears")
def get_render(section_id: str, http: Request):
    with deps(http).store.reading() as s:
        sec = section_or_404(s, section_id, user(http))
        r = render_out(section_id, s.works.latest_render(section_id, s.library.narration(user(http), sec.work_id)))
    if r is None:
        raise HTTPException(404, "no audio for this section yet")
    return r


def _render_file(http: Request, section_id: str, suffix: str | None, narration: str | None):
    d = deps(http)
    with d.store.reading() as s:
        sec = section_or_404(s, section_id, user(http))
        r = s.works.latest_render(section_id, narration or s.library.narration(user(http), sec.work_id))
    if r is None or not r.audio_key:
        raise HTTPException(404, "no audio for this section yet")
    key = r.audio_key if suffix is None else r.audio_key.rsplit(".", 1)[0] + suffix
    path = d.files.local_path(key)
    if path is None or not path.exists():
        raise HTTPException(404, "file not found in storage")
    return path


@router.get("/sections/{section_id}/audio", summary="The MP3, in the version the caller hears or the one asked for",
            responses={200: {"content": {"audio/mpeg": {}}}})
def get_audio(section_id: str, http: Request, narration: str | None = None):
    return FileResponse(str(_render_file(http, section_id, None, narration)), media_type="audio/mpeg")


@router.get("/sections/{section_id}/audio.mp4", summary="The same sound as an MP4, in which players find every moment exactly",
            responses={200: {"content": {"audio/mp4": {}}}, 206: {"content": {"audio/mp4": {}}}})
def get_seekable_audio(section_id: str, http: Request, narration: str | None = None):
    return deps(http).seekable.response(http, _render_file(http, section_id, None, narration))


@router.get("/sections/{section_id}/alignment", summary="Sentence timings of the same audio (read-along)")
def get_alignment(section_id: str, http: Request, narration: str | None = None):
    path = _render_file(http, section_id, ".align.json", narration)
    return JSONResponse(json.loads(path.read_text(encoding="utf-8")))
