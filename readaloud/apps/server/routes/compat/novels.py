"""/api/novels: the old routes, on the repository."""

from __future__ import annotations

import logging
from dataclasses import replace

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import FileResponse

from .....adapters.persistence.sqlite.compat_store import CompatWorkState
from .....base.ids import new_id
from .....base.models import Work, WorkSource
from .....base.vocab import AcquireState
from .....core.catalog import default_visibility
from .....core.given_tags import kind_tags
from .....core.ports.source import SourceRefused
from .....core.sources.identity import canonical_url, source_of
from .....core.tags import clean_tags
from ...book_info import UNTITLED
from ...bookmarks import as_its_site_has_it
from ...give_tags import give_tags
from ...narration import start_narration
from ...ahead import rest_first
from ..pictures import PICTURES
from .common import deps, fire_background, novel_rows, set_activity, user_id, ensure_queued
from .visibility import hidden_works
from .schemas import AddChaptersRequest, NovelRequest, NovelResponse, RenameRequest, TagsUpdate

log = logging.getLogger(__name__)
router = APIRouter()


def _job(job_id: str, novel_id: str, job_type: str, status: str, step: str, now: str) -> dict:
    return {"id": job_id, "novel_id": novel_id, "job_type": job_type, "status": status, "progress_percent": 0,
            "current_step": step, "created_at": now, "updated_at": now}


@router.post("", response_model=dict)
async def request_novel(request: NovelRequest, http: Request):
    """Add a novel by URL and start scraping it. Decision B: a URL whose work already exists
    (same canonical identity) reuses that work. If the caller already has it, only chapters
    past the last known one are fetched (never re-scraped); a second user just gets a library
    entry, with no scraping and no GPU work."""
    d = deps(http)
    now = d.now()
    job_id = new_id()
    uid = user_id(http)
    try:
        link = d.read_link(request.url)
    except SourceRefused as e:
        raise HTTPException(400, str(e)) from None
    site, identity = source_of(link.address, d.site_aliases), canonical_url(link.address, d.site_aliases)
    start_url = request.start_chapter_url or link.address
    with d.store.session() as s:
        existing = s.works.find_by_source(site, identity)
        if existing is not None and d.acquire_source is not None and s.library.entry(uid, existing.id) is None                 and s.works.last_section(existing.id) is not None:
            s.library.ensure_user(uid, now)
            s.library.ensure_entry(uid, existing.id, now)
            s.compat.add_job(_job(job_id, existing.id, "scrape", "completed", "Already in the library: added to yours", now))
            return {"novel_id": existing.id, "job_id": job_id}
        novel_id = existing.id if existing else new_id()
        if existing is None:
            s.library.ensure_user(uid, now)                    # added_by references users
            s.works.save_work(Work(id=novel_id, title=request.title or UNTITLED,
                                   source_lang=link.language or d.legacy_source_lang, kind=link.kind,
                                   acquire_state=AcquireState.PENDING, created_at=now, updated_at=now,
                                   visibility=default_visibility(link.kind), added_by=uid))
            s.works.add_source(WorkSource(novel_id, site, identity, link.address))
            give_tags(s, novel_id, kind_tags(link.kind))
            s.compat.save_state(CompatWorkState(novel_id))
        elif d.acquire_source is not None and s.works.last_section(novel_id) is None:      # a failed one is on its way again
            s.works.save_work(replace(as_its_site_has_it(s, existing, link), acquire_state=AcquireState.PENDING))
        rest_first(s, d, uid, novel_id, now)
        ensure_queued(s, d, novel_id, now)
        set_activity(s, novel_id, "scraping", unpause=True, now=now)
        s.works.touch_work(novel_id, now)
        s.compat.add_job(_job(job_id, novel_id, "scrape", "queued", "Queued — scraping chapters", now))
        if d.acquire_source is not None:
            s.library.ensure_user(uid, now)
            s.library.ensure_entry(uid, novel_id, now)
            if existing is None:
                start_narration(s, d, uid, novel_id, now)
            s.acquire.request(novel_id, remaining=request.max_chapters, start_url=start_url,
                              requested_by=uid, now=now, compat_job_id=job_id, start_number=request.start_number)
    log.info("Launching scrape task for novel %s (%s)", novel_id, start_url)
    if d.acquire_source is not None:
        d.acquire_wake()
    elif d.scrape_and_store is not None:
        fire_background(d.scrape_and_store(novel_id, job_id, start_url, request.max_chapters))
    return {"novel_id": novel_id, "job_id": job_id}


@router.get("", response_model=list[NovelResponse])
def list_novels(http: Request):
    with deps(http).store.reading() as s:
        hidden = hidden_works(s, user_id(http))
        return [r for r in novel_rows(s) if r["id"] not in hidden]


@router.get("/{novel_id}", response_model=NovelResponse)
def get_novel(novel_id: str, http: Request):
    with deps(http).store.reading() as s:
        rows = novel_rows(s, novel_id)
    if not rows:
        raise HTTPException(404, "Novel not found")
    return rows[0]


@router.put("/{novel_id}/tags")
def set_novel_tags(novel_id: str, update: TagsUpdate, http: Request):
    """Replace a novel's tags (trimmed, lowercased, de-duplicated). These are the catalog
    tags, the same for everyone; the old API doesn't know personal ones."""
    try:
        tags = clean_tags(update.tags)
    except ValueError as e:
        raise HTTPException(400, str(e)) from None
    d = deps(http)
    with d.store.session() as s:
        if s.works.get_work(novel_id) is None:
            raise HTTPException(404, "Novel not found")
        s.works.set_tags(novel_id, tags)
    return {"tags": sorted(tags)}


@router.post("/{novel_id}/check-updates", response_model=dict)
async def check_updates(novel_id: str, http: Request):
    d = deps(http)
    now = d.now()
    job_id = new_id()
    with d.store.session() as s:
        if s.works.get_work(novel_id) is None:
            raise HTTPException(404, "Novel not found")
        last = s.works.last_section(novel_id)
        if last is None or not last.source_ref:
            raise HTTPException(400, "No chapters to check updates from")
        url = last.source_ref
        s.compat.add_job(_job(job_id, novel_id, "check_updates", "running", "Checking for new chapters", now))
    fire_background(run_update_check(d, job_id, url))
    return {"job_id": job_id}


async def run_update_check(d, job_id: str, url: str) -> None:
    try:
        has_updates = await d.check_for_updates(url)
        with d.store.session() as s:
            s.compat.update_job(job_id, status="completed", progress_percent=100,
                                current_step="New chapters available" if has_updates else "No new chapters",
                                updated_at=d.now())
    except Exception as e:
        with d.store.session() as s:
            s.compat.update_job(job_id, status="failed", error_message=str(e), updated_at=d.now())


@router.post("/{novel_id}/add-chapters", response_model=dict)
async def add_chapters(novel_id: str, request: AddChaptersRequest, http: Request):
    d = deps(http)
    now = d.now()
    job_id = new_id()
    with d.store.session() as s:
        work = s.works.get_work(novel_id)
        if work is None:
            raise HTTPException(404, "Novel not found")
        if work.kind.is_upload:
            raise HTTPException(400, "This book was added as a file, so there is no site to get chapters from")
        step = "Queued — scraping more chapters"
        if request.max_chapters:
            step = f"Queued — scraping {request.max_chapters} more chapters"
        s.compat.add_job(_job(job_id, novel_id, "scrape", "queued", step, now))
        rest_first(s, d, user_id(http), novel_id, now)
        ensure_queued(s, d, novel_id, now)
        set_activity(s, novel_id, "scraping", unpause=True, now=now)
        s.works.touch_work(novel_id, now)
        if d.acquire_source is not None:     # continue past the last chapter (or from start_url)
            s.acquire.request(novel_id, remaining=request.max_chapters, start_url=request.start_url,
                              requested_by=user_id(http), now=now, compat_job_id=job_id)
    log.info("Launching additional chapter scrape for novel %s", novel_id)
    if d.acquire_source is not None:
        d.acquire_wake()
    elif d.scrape_additional_chapters is not None:
        fire_background(d.scrape_additional_chapters(novel_id, job_id, request.max_chapters, request.start_url))
    return {"job_id": job_id}


@router.patch("/{novel_id}")
def rename_novel(novel_id: str, request: RenameRequest, http: Request):
    d = deps(http)
    with d.store.session() as s:
        w = s.works.get_work(novel_id)
        if w is None:
            raise HTTPException(404, "Novel not found")
        s.works.save_work(replace(w, title=request.title, updated_at=d.now()))
    return {"status": "updated"}


@router.get("/{novel_id}/cover")
def get_cover_image(novel_id: str, http: Request):
    d = deps(http)
    with d.store.reading() as s:
        w = s.works.get_work(novel_id)
    if w is None:
        raise HTTPException(404, "Novel not found")
    if not w.cover_key:
        raise HTTPException(404, "No cover image available")
    path = d.files.local_path(w.cover_key)
    if path is None or not path.exists():
        raise HTTPException(404, "Cover image file not found on disk")
    return FileResponse(str(path), media_type=PICTURES.get(path.suffix, "image/jpeg"))


@router.delete("/{novel_id}")
def delete_novel(novel_id: str, http: Request):
    """Delete a novel, its per-user state, notes, old jobs and files. Its replacement rules
    stay (phase 0 bug 4, kept)."""
    d = deps(http)
    with d.store.session() as s:
        if s.works.get_work(novel_id) is None:
            raise HTTPException(404, "Novel not found")
        s.works.remove_work(novel_id, d.now())
        s.compat.delete_jobs_of(novel_id)
    d.files.delete_prefix(f"legacy/novels/{novel_id}")
    d.wake()
    return {"status": "deleted"}
