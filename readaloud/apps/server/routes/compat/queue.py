"""/api/queue: the old queue routes, on the repository."""

from __future__ import annotations

from fastapi import APIRouter, HTTPException, Request

from .common import (deps, dequeue, enqueue_eligible, live_status_counts, novel_rows, set_activity,
                     status_counts_by_work, user_id)
from .visibility import hidden_works
from .schemas import QueueItemResponse, QueueReorderRequest

router = APIRouter()


@router.get("", response_model=list[QueueItemResponse])
def get_queue(http: Request):
    with deps(http).store.reading() as s:
        rows = {r["id"]: r for r in novel_rows(s)}
        entries = s.queue.entries()
        counts = status_counts_by_work(s, [e.work_id for e in entries])
        out = []
        hidden = hidden_works(s, user_id(http))
        for e in entries:
            if e.work_id in hidden:
                continue
            r = rows[e.work_id]
            out.append({"novel_id": e.work_id, "title": r["title"], "queue_position": e.position,
                        "queue_status": r["queue_status"], "total_chapters": r["total_chapters"],
                        "processed_chapters": r["processed_chapters"],
                        "scraped_chapters": counts[e.work_id]["scraped"]})
        return out


@router.put("/reorder")
def reorder_queue(request: QueueReorderRequest, http: Request):
    """Reorder the queue. The listed novels go first, in the given order; any queued novel
    left out keeps its relative order after them, so no two share a position (phase 0 bug 6,
    fixed). Someone else's private book keeps its place: the caller can't see that it is there."""
    d = deps(http)
    now = d.now()
    with d.store.session() as s:
        current = [e.work_id for e in s.queue.entries()]
        before = {e.work_id: e.position for e in s.queue.entries()}
        listed: list[str] = []
        hidden = hidden_works(s, user_id(http))
        for novel_id in request.novel_ids:
            if novel_id not in before or novel_id in hidden:
                raise HTTPException(400, f"Novel {novel_id} is not in the queue")
            if novel_id not in listed:
                listed.append(novel_id)
        seen = iter(listed + [w for w in current if w not in listed and w not in hidden])
        order = [w if w in hidden else next(seen) for w in current]
        s.queue.set_positions(order, now)
        for pos, work_id in enumerate(order, 1):
            if work_id in listed or before[work_id] != pos:
                s.works.touch_work(work_id, now)
    d.wake()
    return {"status": "reordered"}


def _queued_work(s, novel_id: str):
    if s.works.get_work(novel_id) is None:
        raise HTTPException(404, "Novel not found")
    entry = s.queue.entry(novel_id)
    if entry is None:
        raise HTTPException(400, "Novel is not in the queue")
    return entry


@router.delete("/{novel_id}")
def remove_from_queue(novel_id: str, http: Request):
    """Remove a novel from the queue. Its chapters are kept, whatever their status (phase 0
    bug 1, fixed: this used to delete scraped and error chapters)."""
    d = deps(http)
    now = d.now()
    with d.store.session() as s:
        _queued_work(s, novel_id)
        dequeue(s, novel_id, now)
        s.compat.update_jobs_where(novel_id, ("queued", "running"), status="cancelled",
                                   current_step="Removed from queue", updated_at=now)
        s.works.touch_work(novel_id, now)
    d.wake()
    return {"status": "removed"}


@router.put("/{novel_id}/pause")
def pause_novel(novel_id: str, http: Request):
    d = deps(http)
    now = d.now()
    with d.store.session() as s:
        entry = _queued_work(s, novel_id)
        if entry.paused:
            return {"status": "already_paused"}
        set_activity(s, novel_id, None, now=now)
        s.queue.set_paused(novel_id, True, now)
        s.works.touch_work(novel_id, now)
    return {"status": "paused"}


@router.put("/{novel_id}/resume")
def resume_novel(novel_id: str, http: Request):
    d = deps(http)
    now = d.now()
    with d.store.session() as s:
        entry = _queued_work(s, novel_id)
        if not entry.paused:
            return {"status": "not_paused"}
        s.queue.set_paused(novel_id, False, now)
        s.works.touch_work(novel_id, now)
    d.wake()
    return {"status": "resumed"}


@router.post("/{novel_id}")
def add_to_queue(novel_id: str, http: Request):
    d = deps(http)
    now = d.now()
    with d.store.session() as s:
        work = s.works.get_work(novel_id)
        if work is None:
            raise HTTPException(404, "Novel not found")
        if s.queue.entry(novel_id) is not None:
            raise HTTPException(400, "Novel is already in the queue")
        waiting = live_status_counts(s, novel_id)["scraped" if work.needs_translation else "translated"]
        if waiting == 0:
            raise HTTPException(400, "No scraped chapters to process — scrape first")
        entry = s.queue.add(novel_id, now)
        enqueue_eligible(s, d, novel_id, now)
        s.works.touch_work(novel_id, now)
    d.wake()
    return {"status": "queued", "queue_position": entry.position}
