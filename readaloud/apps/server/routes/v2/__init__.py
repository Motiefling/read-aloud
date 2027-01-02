"""/api/v2: the documented API for the future frontend, on the core (docs/api/v2.md).

A skeleton: the catalog (browse what the caller can see, share a work), read endpoints for works,
sections (with stage states), renders and the queue, plus the user's library (add by id or URL,
remove, progress). Every route respects work visibility (``core.catalog``, DESIGN_LOG D12).
The current PWA stays on the compat routes.
What isn't built yet is listed in ``UNFINISHED`` and returned by ``GET /api/v2``.
"""

from __future__ import annotations

from fastapi import APIRouter, Request

from . import ahead, bookmarks, catalog, glossary, library, narrations, numbers, queue, removed, skipped, sources, stop_points, text, uploads, voices, worker, works
from .schemas import ApiIndex

VERSION = "2.0.0-skeleton"
UNFINISHED = [
    "adding new works by URL (a file can be uploaded) and fetching more chapters; a URL already in the catalog works",
    "queue changes: add, remove, reorder, pause",
    "retry, re-translate and re-narrate a section",
    "reading listened marks and marking single sections; notes, replacement rules, user settings",
    "a section's source text (its translation is at /sections/{section_id}/text)",
    "events (a websocket or server-sent events) instead of polling",
    "status in the new vocabulary (today's values are the compat API's)",
]

router = APIRouter()


@router.get("", response_model=ApiIndex, summary="What this API offers and what is not built yet")
def index(http: Request):
    d = http.app.state.deps
    return {"version": VERSION, "user": d.identity.user_for(http.headers),
            "resources": {"catalog": "/api/v2/catalog", "works": "/api/v2/works",
                          "sections": "/api/v2/works/{work_id}/sections", "place": "/api/v2/works/{work_id}/place", "names": "/api/v2/works/{work_id}/names",
                          "section": "/api/v2/sections/{section_id}", "narrations": "/api/v2/works/{work_id}/narrations",
                          "guesses": "/api/v2/works/{work_id}/guesses",
                          "ahead": "/api/v2/works/{work_id}/ahead", "skipped": "/api/v2/works/{work_id}/skipped", "removed": "/api/v2/works/{work_id}/removed", "stop_points": "/api/v2/stop-points", "library": "/api/v2/library", "bookmarks": "/api/v2/bookmarks",
                          "queue": "/api/v2/queue", "worker": "/api/v2/worker",
                          "sources": "/api/v2/sources", "uploads": "/api/v2/uploads", "voices": "/api/v2/voices", "docs": "/docs#/v2"},
            "unfinished": UNFINISHED}


router.include_router(catalog.router)
router.include_router(works.router)
router.include_router(numbers.router)
router.include_router(text.router)
router.include_router(glossary.router)
router.include_router(bookmarks.router)
router.include_router(library.router)
router.include_router(narrations.router)
router.include_router(ahead.router)
router.include_router(stop_points.router)
router.include_router(skipped.router)
router.include_router(removed.router)
router.include_router(queue.router)
router.include_router(worker.router)
router.include_router(sources.router)
router.include_router(uploads.router)
router.include_router(voices.router)
