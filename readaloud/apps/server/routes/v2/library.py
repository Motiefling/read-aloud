"""/api/v2 library: the signed-in user's entries and progress. The user comes from the identity
adapter (the Tailscale login header); nobody sees or changes another user's library."""

from __future__ import annotations

from fastapi import APIRouter, HTTPException, Request, Response

from .....base.models import Progress
from .....core.catalog import can_see
from .....core.sources.identity import canonical_url, source_of
from .....core.tags import clean_tags
from .schemas import (AddToLibraryIn, LibraryEntryOut, ListenedThroughIn, ListenedThroughOut, ProgressIn, ProgressOut,
                      TagsIn)
from .works import deps, user

router = APIRouter()


def progress_out(view) -> dict | None:
    if view is None:
        return None
    p = view.progress
    return {"section_id": p.section_id, "number": view.number, "position_s": p.position_s, "speed": p.speed,
            "block_id": p.block_id, "updated_at": p.updated_at}


def entry_out(entry, work, progress, counts) -> dict:
    return {"work_id": entry.work_id, "title": work.title, "added_at": entry.added_at, "tags": list(entry.tags),
            "preset_hash": entry.preset_hash, "progress": progress_out(progress), "sections": sum(counts.values()),
            "status_counts": dict(counts)}


@router.get("/library", response_model=list[LibraryEntryOut], summary="The signed-in user's library")
def list_library(http: Request):
    uid = user(http)
    with deps(http).store.session() as s:
        entries = [e for e in s.library.entries(uid) if can_see(s.works.get_work(e.work_id), uid)]
        progress = {p.work_id: p for p in s.library.all_progress(uid)}
        counts = s.works.status_counts([e.work_id for e in entries])
        return [entry_out(e, s.works.get_work(e.work_id), progress.get(e.work_id), counts.get(e.work_id, {}))
                for e in entries]


def _live_entry(s, uid: str, work_id: str):
    e = s.library.entry(uid, work_id)
    if e is None or e.removed_at is not None:
        raise HTTPException(404, "this work is not in your library")
    return e


@router.put("/library/{work_id}", response_model=LibraryEntryOut, summary="Add a work to the library",
            description="Idempotent. A work removed earlier comes back with its progress, listened marks and tags.")
def add_to_library(work_id: str, http: Request):
    d, uid = deps(http), user(http)
    with d.store.session() as s:
        work = s.works.get_work(work_id)
        if work is None or not can_see(work, uid):
            raise HTTPException(404, "work not found")
        return _add(s, d, uid, work)


def _add(s, d, uid: str, work) -> dict:
    """A library entry only: no fetching, no queueing, no GPU work."""
    s.library.add_entry(uid, work.id, d.now())
    entry = s.library.entry(uid, work.id)
    return entry_out(entry, work, s.library.progress(uid, work.id), s.works.status_counts([work.id]).get(work.id, {}))


@router.post("/library", response_model=LibraryEntryOut, summary="Add a catalog work to the library, by id or URL",
             description="With `url`: a work already in the catalog under that source address (in any form the "
                         "site uses) is just added to your library, with no fetching and no GPU work. A URL that "
                         "isn't in the catalog yet answers 404: adding new works is not in /api/v2 yet.")
def add_by_id_or_url(body: AddToLibraryIn, http: Request):
    if bool(body.work_id) == bool(body.url):
        raise HTTPException(400, "give exactly one of work_id and url")
    d, uid = deps(http), user(http)
    with d.store.session() as s:
        work = (s.works.get_work(body.work_id) if body.work_id
                else s.works.find_by_source(source_of(body.url, d.site_aliases), canonical_url(body.url, d.site_aliases)))
        if work is None or not can_see(work, uid):
            raise HTTPException(404, "not in the catalog" + ("" if body.work_id else
                                ": adding new works is not in /api/v2 yet (the current app's Add novel does it)"))
        return _add(s, d, uid, work)


@router.delete("/library/{work_id}", status_code=204, summary="Remove a work from the library",
               description="Hides the entry; nothing is deleted. The work itself stays for everyone else.")
def remove_from_library(work_id: str, http: Request):
    d, uid = deps(http), user(http)
    with d.store.session() as s:
        if not s.library.remove_entry(uid, work_id, d.now()):
            raise HTTPException(404, "this work is not in your library")
    return Response(status_code=204)


@router.put("/library/{work_id}/tags", response_model=LibraryEntryOut, summary="Replace the user's tags on a work",
            description="Each user has their own tags. (The old API keeps one shared set, on one user's entry.)")
def set_tags(work_id: str, body: TagsIn, http: Request):
    d, uid = deps(http), user(http)
    try:
        tags = clean_tags(body.tags)
    except ValueError as e:
        raise HTTPException(400, str(e)) from None
    with d.store.session() as s:
        entry = _live_entry(s, uid, work_id)
        work = s.works.get_work(work_id)
        if not can_see(work, uid):
            raise HTTPException(404, "work not found")
        s.library.set_tags(entry.id, tags)
        return entry_out(s.library.entry(uid, work_id), work, s.library.progress(uid, work_id),
                         s.works.status_counts([work_id]).get(work_id, {}))


@router.post("/library/{work_id}/listened-through", response_model=ListenedThroughOut,
             summary="Mark every section up to one as listened",
             description="For someone who read the start elsewhere. Sections already marked keep their date.")
def mark_listened_through(work_id: str, body: ListenedThroughIn, http: Request):
    d, uid = deps(http), user(http)
    now = d.now()
    with d.store.session() as s:
        work = s.works.get_work(work_id)
        if work is None or not can_see(work, uid):
            raise HTTPException(404, "work not found")
        already = {m.section_id for m in s.library.listened(uid) if m.work_id == work_id}
        new = [x.id for x in s.works.sections(work_id) if x.ordinal <= body.ordinal and x.id not in already]
        for section_id in new:
            s.library.mark_listened(uid, work_id, section_id, now)
        return {"marked": len(new)}


@router.get("/library/{work_id}/progress", response_model=ProgressOut | None, summary="Where the user is in a work")
def get_progress(work_id: str, http: Request):
    uid = user(http)
    with deps(http).store.session() as s:
        _live_entry(s, uid, work_id)
        return progress_out(s.library.progress(uid, work_id))


@router.put("/library/{work_id}/progress", response_model=ProgressOut, summary="Save where the user is in a work",
            description="Playing a work puts it on the shelf: a removed entry comes back (with its listened "
                        "marks and tags), a missing one is created.")
def save_progress(work_id: str, body: ProgressIn, http: Request):
    d, uid = deps(http), user(http)
    now = d.now()
    with d.store.session() as s:
        work = s.works.get_work(work_id)
        if work is None or not can_see(work, uid):
            raise HTTPException(404, "work not found")
        entry = s.library.add_entry(uid, work_id, now)
        sec = s.works.section(body.section_id)
        if sec is None or sec.work_id != work_id or sec.removed_at is not None:
            raise HTTPException(400, "section_id is not a section of this work")
        old = s.library.progress(uid, work_id)
        speed = body.speed if body.speed is not None else (old.progress.speed if old else None)
        extra = {"speed": speed} if speed is not None else {}           # else the model default
        s.library.save_progress(uid, work_id, Progress(entry_id=entry.id, section_id=sec.id, updated_at=now,
                                                       position_s=body.position_s, block_id=body.block_id,
                                                       **extra), now)
        return progress_out(s.library.progress(uid, work_id))
