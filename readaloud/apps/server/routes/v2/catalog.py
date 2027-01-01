"""/api/v2 catalog (D12): browse every work the caller can see, and share or unshare a work.

The catalog is the shared shelf of a media server: everyone browses it, and each user's library
is their own shelf. Catalog works plus the caller's own private works are listed; another
user's private works never are.

The tags shown and filtered by are the caller's own, from the works on their shelf.
"""

from __future__ import annotations

from collections import Counter
from typing import Literal

from fastapi import APIRouter, HTTPException, Query, Request

from .....base.vocab import Visibility
from .....core.catalog import can_see, visibility_change_refused
from ...bookmarks import bookmarks, known_hosts
from .catalog_schemas import CatalogPage, TagCount
from .schemas import VisibilityIn, WorkSummary
from .works import deps, user, visible_work, work_summary

router = APIRouter()


@router.get("/catalog", response_model=CatalogPage, summary="Browse the works visible to the caller",
            description="Catalog works plus the caller's own private ones, without bookmarks. Filters combine.")
def browse(http: Request, q: str | None = Query(None, description="text in the title, original title or author"),
           kind: str | None = Query(None, description="web_serial, upload_epub, ..."),
           source: str | None = Query(None, description="the site, e.g. funs.me"),
           source_lang: str | None = Query(None, description="e.g. zh"),
           in_library: bool | None = Query(None, description="true: only works on your shelf; false: only others"),
           tag: list[str] = Query([], description="only works with this tag of the caller's own; repeat it for more, all must fit"),
           without: list[str] = Query([], description="only works without this tag of the caller's own; can be repeated"),
           sort: Literal["title", "newest", "oldest", "played", "longest"] = "title",
           offset: int = Query(0, ge=0), limit: int = Query(100, ge=1, le=500)):
    uid = user(http)
    with deps(http).store.reading() as s:
        total, works = s.works.catalog(uid, text=q, kind=kind, source=source, source_lang=source_lang,
                                       in_library=in_library, tags=tag, without=without,
                                       sort=sort, offset=offset, limit=limit, hosts=known_hosts(deps(http)))
        counts = s.works.status_counts([w.id for w in works])
        queued = {e.work_id for e in s.queue.entries()}
        shelf = {e.work_id: e for e in s.library.entries(uid)}
        items = [{**work_summary(w, counts.get(w.id, {}), w.id in queued, uid), "in_library": w.id in shelf,
                  "tags": list(shelf[w.id].tags) if w.id in shelf else []}
                 for w in works]
        return {"total": total, "offset": offset, "limit": limit, "works": items}


@router.get("/catalog/tags", response_model=list[TagCount], summary="The caller's own tags, the most used first")
def tags(http: Request):
    uid = user(http)
    with deps(http).store.reading() as s:
        links = bookmarks(s, deps(http))
        used = Counter(t for e in s.library.entries(uid) if e.tags and e.work_id not in links and can_see(s.works.get_work(e.work_id), uid) for t in e.tags)
        return [{"tag": t, "works": n} for t, n in sorted(used.items(), key=lambda x: (-x[1], x[0]))]


@router.put("/works/{work_id}/visibility", response_model=WorkSummary, summary="Share or unshare a work",
            description="Only whoever added the work. Sharing (private to catalog) is always allowed; taking a "
                        "work out of the catalog is refused (409) while other users have it in their library.")
def set_visibility(work_id: str, body: VisibilityIn, http: Request):
    d, uid = deps(http), user(http)
    new = Visibility(body.visibility)
    with d.store.session() as s:
        work = visible_work(s, work_id, uid)
        others = [u for u in s.works.followers(work_id) if u != uid]
        why = visibility_change_refused(work, uid, new, len(others))
        if why:
            raise HTTPException(403 if work.added_by != uid else 409, why)
        if new is not work.visibility:
            s.works.set_visibility(work_id, new.value, d.now())
        work = s.works.get_work(work_id)
        q = s.queue.entry(work_id)
        return work_summary(work, s.works.status_counts([work_id]).get(work_id, {}), q is not None, uid)
