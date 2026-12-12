"""/api/v2: the documented API for the future frontend, on the core (docs/api/v2.md).

A skeleton: read endpoints for works, sections (with stage states), renders and the queue,
plus the user's library (add, remove, progress). The current PWA stays on the compat routes.
What isn't built yet is listed in ``UNFINISHED`` and returned by ``GET /api/v2``.
"""

from __future__ import annotations

from fastapi import APIRouter, Request

from . import library, queue, works
from .schemas import ApiIndex

VERSION = "2.0.0-skeleton"
UNFINISHED = [
    "adding works (by URL or file upload) and fetching more chapters",
    "queue changes: add, remove, reorder, pause",
    "retry, re-translate and re-narrate a section",
    "listened marks, tags, notes, replacement rules, user settings",
    "voice presets: list them, pick one per library entry; renders for more than the latest preset",
    "section text (source and translation) for read-along",
    "events (a websocket or server-sent events) instead of polling",
    "status in the new vocabulary (today's values are the compat API's)",
]

router = APIRouter()


@router.get("", response_model=ApiIndex, summary="What this API offers and what is not built yet")
def index(http: Request):
    d = http.app.state.deps
    return {"version": VERSION, "user": d.identity.user_for(http.headers),
            "resources": {"works": "/api/v2/works", "sections": "/api/v2/works/{work_id}/sections",
                          "section": "/api/v2/sections/{section_id}", "library": "/api/v2/library",
                          "queue": "/api/v2/queue", "docs": "/docs#/v2"},
            "unfinished": UNFINISHED}


router.include_router(works.router)
router.include_router(library.router)
router.include_router(queue.router)
