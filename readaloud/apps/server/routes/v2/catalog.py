"""/api/v2 catalog (D12): browse every work the caller can see, and share or unshare a work.

The catalog is the shared shelf of a media server: everyone browses it, and each user's library
is their own shelf. Catalog works plus the caller's own private works are listed; another
user's private works never are.

A work has catalog tags, which everybody who can see it sees and can change, like replacement rules, and each
listener's own tags, from the works on their shelf. Filters take both.
"""

from __future__ import annotations

from collections import Counter
from typing import Literal

from fastapi import APIRouter, HTTPException, Query, Request

from .....base.vocab import Visibility
from .....core.catalog import can_see, visibility_change_refused
from .....core.tags import clean_tags
from ...bookmarks import bookmarks
from .catalog_schemas import CatalogPage, CatalogTags, TagChange, TagCount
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
           tag: list[str] = Query([], description="only works with this tag; repeat it for more, all must fit"),
           without: list[str] = Query([], description="only works without this tag; can be repeated"),
           sort: Literal["title", "newest", "oldest", "played", "longest"] = "title",
           offset: int = Query(0, ge=0), limit: int = Query(100, ge=1, le=500)):
    uid = user(http)
    with deps(http).store.reading() as s:
        total, works = s.works.catalog(uid, text=q, kind=kind, source=source, source_lang=source_lang,
                                       in_library=in_library, tags=tag, without=without,
                                       sort=sort, offset=offset, limit=limit, hosts=deps(http).known_hosts)
        counts = s.works.status_counts([w.id for w in works], fetching=True)
        queued = {e.work_id for e in s.queue.entries()}
        shared = s.works.tags()
        shelf = {e.work_id: e for e in s.library.entries(uid)}
        items = [{**work_summary(w, counts.get(w.id, {}), w.id in queued, uid), "in_library": w.id in shelf,
                  "tags": list(shelf[w.id].tags) if w.id in shelf else [], "catalog_tags": shared.get(w.id, [])}
                 for w in works]
        return {"total": total, "offset": offset, "limit": limit, "works": items}


@router.get("/catalog/tags", response_model=list[TagCount], summary="The tags in the catalog, the most used first",
            description="Catalog tags and the caller's own. One that is both counts each work once.")
def tags(http: Request):
    uid = user(http)
    with deps(http).store.reading() as s:
        links = bookmarks(s, deps(http))
        shared, own = s.works.tags(), {e.work_id: e.tags for e in s.library.entries(uid)}
        books = [w.id for w in s.works.list_works() if can_see(w, uid) and w.id not in links]
        used = Counter(t for id in books for t in {*shared.get(id, ()), *own.get(id, ())})
        in_catalog = {t for id in books for t in shared.get(id, ())}
        return [{"tag": t, "works": n, "shared": t in in_catalog} for t, n in sorted(used.items(), key=lambda x: (-x[1], x[0]))]


@router.patch("/works/{work_id}/tags", response_model=CatalogTags, summary="Change a work's catalog tags, for everybody",
              description="Adds and removes, so that two people changing tags at once don't undo each other. 400 with the reason "
                          "in words: a tag is too long, or there are too many.")
def change_tags(work_id: str, body: TagChange, http: Request):
    with deps(http).store.session() as s:
        visible_work(s, work_id, user(http))
        try:
            gone = clean_tags(body.remove)
            tags = clean_tags([*(t for t in s.works.tags(work_id).get(work_id, []) if t not in gone), *body.add])
        except ValueError as e:
            raise HTTPException(400, str(e)) from None
        s.works.set_tags(work_id, tags)
        return {"catalog_tags": sorted(tags)}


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
        return work_summary(work, s.works.status_counts([work_id], fetching=True).get(work_id, {}), q is not None, uid)
