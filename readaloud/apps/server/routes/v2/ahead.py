"""/api/v2: how many chapters of a work to keep ready ahead of the caller (DESIGN_LOG D42)."""

from __future__ import annotations

from fastapi import APIRouter, HTTPException, Request

from ... import ahead
from .schemas import AheadChoicesOut, AheadIn
from .works import deps, user, visible_work

router = APIRouter()


def _state(s, d, uid: str, work) -> dict:
    counts = s.works.status_counts([work.id], fetching=True, wanted=True).get(work.id, {})
    entry = s.queue.entry(work.id)
    waiting = sum(counts.get(x, 0) for x in ("fetching", "scraped", "translated"))
    return {**ahead.state(s, d, uid, work.id, waiting if entry else 0, bool(entry and entry.paused)), "in_queue": entry is not None,
            "choices": list(d.ready_ahead_choices), "usual": d.ready_ahead}


@router.get("/works/{work_id}/ahead", response_model=AheadChoicesOut, summary="How many chapters are kept ready ahead of the caller")
def get_ahead(work_id: str, http: Request):
    d, uid = deps(http), user(http)
    with d.store.reading() as s:
        return _state(s, d, uid, visible_work(s, work_id, uid))


@router.put("/works/{work_id}/ahead", response_model=AheadChoicesOut, summary="Choose how many",
            description="Puts the work on the caller's shelf and in the queue. The others with the work keep their own choice.")
def set_ahead(work_id: str, body: AheadIn, http: Request):
    d, uid = deps(http), user(http)
    now = d.now()
    with d.store.session() as s:
        work = visible_work(s, work_id, uid)
        if body.chapters == "none":
            ahead.pause(s, d, uid, work, now)
        elif body.chapters is None or body.chapters == "whole":
            ahead.choose(s, d, uid, work, now, whole=body.chapters == "whole")
        elif body.chapters in d.ready_ahead_choices:
            ahead.choose(s, d, uid, work, now, keep=body.chapters)
        else:
            raise HTTPException(400, f"choose one of {', '.join(map(str, d.ready_ahead_choices))}")
        s.works.touch_work(work_id, now)
        out = _state(s, d, uid, work)
    d.wake()
    return out


@router.post("/works/{work_id}/ahead/more", response_model=AheadChoicesOut, summary="Get the next batch now")
def get_more(work_id: str, http: Request):
    d, uid = deps(http), user(http)
    with d.store.session() as s:
        work = visible_work(s, work_id, uid)
        ahead.get_more(s, d, uid, work, d.now())
        out = _state(s, d, uid, work)
    d.wake()
    return out
