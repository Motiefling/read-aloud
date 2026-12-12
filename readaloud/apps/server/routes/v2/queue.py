"""/api/v2 queue (read only): the works being processed, in order (only those the caller can see)."""

from __future__ import annotations

from fastapi import APIRouter, Request

from .....core.catalog import can_see
from .schemas import QueueItemOut
from .works import deps, user

router = APIRouter()


@router.get("/queue", response_model=list[QueueItemOut], summary="The processing queue, in order")
def get_queue(http: Request):
    uid = user(http)
    with deps(http).store.session() as s:
        entries = [e for e in s.queue.entries() if (w := s.works.get_work(e.work_id)) is not None and can_see(w, uid)]
        counts = s.works.status_counts([e.work_id for e in entries])
        out = []
        for e in entries:
            work = s.works.get_work(e.work_id)
            c = counts.get(e.work_id, {})
            out.append({"work_id": e.work_id, "title": work.title if work else "", "position": e.position,
                        "paused": e.paused, "sections": sum(c.values()), "status_counts": dict(c)})
        return out
