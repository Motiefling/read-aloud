"""/api/v2 queue (read only): the works being processed, in order (only those the caller can see)."""

from __future__ import annotations

from fastapi import APIRouter, Request

from .....core.catalog import can_see
from ...ahead import state
from .schemas import QueueItemOut
from .entries import cover_url, reading_out
from .works import deps, user

router = APIRouter()


@router.get("/queue", response_model=list[QueueItemOut], summary="The processing queue, in order")
def get_queue(http: Request):
    uid = user(http)
    with deps(http).store.reading() as s:
        found = [(e, s.works.get_work(e.work_id)) for e in s.queue.entries()]
        entries = [(e, w) for e, w in found if w is not None and can_see(w, uid)]
        counts = s.works.status_counts([w.id for _, w in entries], fetching=True, wanted=True)
        out, problems = [], s.acquire.problems()
        for e, work in entries:
            c = counts[e.work_id]
            out.append({"work_id": e.work_id, "title": work.title, "original_title": work.original_title,
                        "source_lang": work.source_lang, "cover_url": cover_url(work), "kind": work.kind.value,
                        "acquire_state": work.acquire_state.value, "reading": reading_out(deps(http), work.id),
                        "problem": problems.get(work.id), "position": e.position,
                        "sections": sum(c.values()), "status_counts": dict(c),
                        **state(s, deps(http), uid, work.id, c["fetching"] + c["scraped"] + c["translated"], e.paused)})
        return out
