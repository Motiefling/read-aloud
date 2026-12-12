"""/api/v2 queue (read only): the works being processed, in order."""

from __future__ import annotations

from fastapi import APIRouter, Request

from .schemas import QueueItemOut
from .works import deps

router = APIRouter()


@router.get("/queue", response_model=list[QueueItemOut], summary="The processing queue, in order")
def get_queue(http: Request):
    with deps(http).store.session() as s:
        entries = s.queue.entries()
        counts = s.works.status_counts([e.work_id for e in entries])
        out = []
        for e in entries:
            work = s.works.get_work(e.work_id)
            c = counts.get(e.work_id, {})
            out.append({"work_id": e.work_id, "title": work.title if work else "", "position": e.position,
                        "paused": e.paused, "sections": sum(c.values()), "status_counts": dict(c)})
        return out
