"""/api/v2 bookmarks: links to novels on sites that can't be read yet, on the caller's shelf (DESIGN_LOG D46).
They come with the rest of it (GET /library), each with a ``bookmark``."""

from __future__ import annotations

from urllib.parse import urlsplit

from fastapi import APIRouter, HTTPException, Request

from .....core.sources.identity import source_of
from ...bookmarks import keep, try_again
from .schemas import BookmarkedOut, BookmarkIn, TriedOut, TryAgainIn
from .works import deps, user

router = APIRouter()


@router.post("/bookmarks", response_model=BookmarkedOut, summary="Keep a link to a novel whose site can't be read",
             description="It goes on the caller's shelf. Nothing is fetched or queued, and the page isn't looked at. "
                         "409: this site can be read, so the book itself can be added.")
def add_bookmark(body: BookmarkIn, http: Request):
    d, uid, url = deps(http), user(http), body.url.strip()
    try:
        parts = urlsplit(url)
        fine = parts.scheme in ("http", "https") and "." in (parts.hostname or "")
    except ValueError:
        fine = False
    if not fine:
        raise HTTPException(400, "this is not a web address")
    if not d.sites or source_of(url) in d.known_hosts:
        raise HTTPException(409, "books can be added from this site")
    with d.store.session() as s:
        kept = keep(s, d, uid, url, (body.title or "").strip() or None, d.now())
    if kept is None:
        raise HTTPException(404, "work not found")
    work, known = kept
    return {"work_id": work.id, "known": known}


@router.post("/library/retry", response_model=TriedOut, summary="Try to fetch books without chapters again",
             description="For bookmarks, and for books whose site failed. Those whose site can be read go in the queue. "
                         "Books that have chapters, are being fetched or aren't on the caller's shelf are skipped.")
def retry(body: TryAgainIn, http: Request):
    d, uid = deps(http), user(http)
    with d.store.session() as s:
        now = d.now()
        tried = {id: try_again(s, d, uid, id, now) for id in dict.fromkeys(body.work_ids)}
    queued = [id for id, worked in tried.items() if worked]
    if queued:
        d.acquire_wake()
    return {"queued": queued, "unsupported": [id for id, worked in tried.items() if worked is False]}
