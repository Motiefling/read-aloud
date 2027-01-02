"""/api/v2: chapters the caller takes out of their own copy of a work (DESIGN_LOG D56)."""

from __future__ import annotations

from fastapi import APIRouter, HTTPException, Request

from ... import removed
from .schemas import RemovedIn, RemovedOut
from .works import deps, user, visible_work

router = APIRouter()


@router.get("/works/{work_id}/removed", response_model=RemovedOut,
            summary="The chapters the caller removed, and those that are probably an author's note")
def get_removed(work_id: str, http: Request):
    with deps(http).store.reading() as s:
        visible_work(s, work_id, user(http))
        return removed.overview(s, user(http), work_id)


@router.patch("/works/{work_id}/removed", response_model=RemovedOut, summary="Remove chapters, or put them back",
              description="Only for the caller, and nothing is deleted. Puts the work on their shelf. A chapter that everybody with the "
                          "work on their shelf removed isn't translated or narrated, until one of them puts it back.")
def change_removed(work_id: str, body: RemovedIn, http: Request):
    d, uid = deps(http), user(http)
    with d.store.session() as s:
        visible_work(s, work_id, uid)
        try:
            removed.change(s, d, uid, work_id, body.remove, body.keep)
        except removed.NoChapters as e:
            raise HTTPException(400, str(e)) from None
        out = removed.overview(s, uid, work_id)
    if body.keep:
        d.wake()
        d.acquire_wake()
    return out
