"""/api/v2: the chapters before the one a book was started at (DESIGN_LOG D49)."""

from __future__ import annotations

from fastapi import APIRouter, HTTPException, Request

from .....core.ports.document import DocumentError
from ... import skipped
from .schemas import HideSkippedIn, SkippedAskedOut, SkippedIn, SkippedOut
from .works import deps, user, visible_work

router = APIRouter()


@router.post("/works/{work_id}/skipped", response_model=SkippedAskedOut, summary="Get skipped chapters after all",
             description="Puts the work on the caller's shelf and in the queue. As many as they keep ready come before "
                         "everything else, the rest when somebody gets near them.")
def get_skipped(work_id: str, body: SkippedIn, http: Request):
    d, uid = deps(http), user(http)
    with d.store.session() as s:
        work = visible_work(s, work_id, uid)
        try:
            asked = skipped.ask_for(s, d, uid, work, d.now(), body.chapters, body.section_id)
        except DocumentError as e:
            raise HTTPException(400, str(e)) from None
        out = {**skipped.state(s, uid, work_id), "asked": asked}
    d.acquire_wake()
    return out


@router.put("/works/{work_id}/skipped", response_model=SkippedOut, summary="Hide or show them in the caller's chapter list")
def hide_skipped(work_id: str, body: HideSkippedIn, http: Request):
    d, uid = deps(http), user(http)
    with d.store.session() as s:
        visible_work(s, work_id, uid)
        skipped.hide(s, uid, work_id, body.hidden, d.now())
        return skipped.state(s, uid, work_id)
