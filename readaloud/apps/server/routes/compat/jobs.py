"""/api/jobs: the old whole-novel jobs (kept in compat_jobs), on the repository."""

from __future__ import annotations

import logging

from fastapi import APIRouter, HTTPException, Request

from .....adapters.persistence.sqlite.compat_store import CompatWorkState
from .....base.ids import new_id
from ...narration import narrate_source_again
from .common import (deps, dequeue, enqueue_translate, ensure_queued, fire_background, live_status_counts,
                     section_status, set_activity, user_id)
from .novels import _job, run_update_check
from .visibility import hidden_works
from .schemas import JobResponse

log = logging.getLogger(__name__)
router = APIRouter()


@router.get("", response_model=list[JobResponse])
def list_jobs(http: Request):
    with deps(http).store.reading() as s:
        hidden = hidden_works(s, user_id(http))
        return [j for j in s.compat.jobs() if j["novel_id"] not in hidden]


@router.get("/{job_id}", response_model=JobResponse)
def get_job(job_id: str, http: Request):
    with deps(http).store.reading() as s:
        job = s.compat.job(job_id)
    if job is None:
        raise HTTPException(404, "Job not found")
    return job


@router.post("/{job_id}/retry", response_model=dict)
async def retry_job(job_id: str, http: Request):
    """Retry an interrupted or failed job: scrape jobs re-scrape, update checks re-check,
    processing jobs re-queue the novel with its errored chapters reset."""
    d = deps(http)
    now = d.now()
    gone = False
    with d.store.session() as s:
        old = s.compat.job(job_id)
        if old is None:
            raise HTTPException(404, "Job not found")
        if old["status"] not in ("interrupted", "failed"):
            raise HTTPException(400, f"Job is {old['status']}, not retryable")
        novel_id = old["novel_id"]
        work = s.works.get_work(novel_id)
        if work is None:
            s.compat.delete_job(job_id)
            gone = True
        else:
            s.compat.update_job(job_id, status="cancelled", current_step="Superseded by retry", updated_at=now)
            job_type = old["job_type"]
            if job_type == "check_updates":
                last = s.works.last_section(novel_id)
                if last is None or not last.source_ref:
                    raise HTTPException(400, "No chapters to check updates from")
                new_job = new_id()
                s.compat.add_job(_job(new_job, novel_id, "check_updates", "running", "Checking for new chapters", now))
                result = ("check", new_job, last.source_ref)
            elif job_type in ("scrape", "scrape_only"):
                new_job = new_id()
                s.compat.add_job(_job(new_job, novel_id, "scrape", "queued", "Queued — retrying scrape", now))
                ensure_queued(s, d, novel_id, now)
                set_activity(s, novel_id, "scraping", unpause=True, now=now)   # unpauses (phase 0 bug 8, kept)
                s.works.touch_work(novel_id, now)
                sources = s.works.sources(novel_id)
                result = ("scrape", new_job, sources[0].added_url if sources else "")
            else:
                for sec in s.works.sections(novel_id):
                    if section_status(s, sec.id) == "error":
                        if work.needs_translation:
                            enqueue_translate(s, sec.id, now)
                        else:
                            narrate_source_again(s, d, work, sec, now)
                ensure_queued(s, d, novel_id, now)
                set_activity(s, novel_id, None, unpause=True, now=now)
                s.works.touch_work(novel_id, now)
                result = ("requeue", job_id, None)
    if gone:
        raise HTTPException(410, "Novel no longer exists")
    kind, new_job, url = result
    if kind == "check":
        fire_background(run_update_check(d, new_job, url))
        return {"job_id": new_job, "status": "running"}
    if kind == "scrape":
        log.info("Retrying scrape for novel %s", novel_id)
        if d.scrape_and_store is not None:
            fire_background(d.scrape_and_store(novel_id, new_job, url))
        return {"job_id": new_job, "status": "queued"}
    d.wake()
    return {"job_id": job_id, "status": "requeued"}


@router.delete("/{job_id}")
def cancel_job(job_id: str, http: Request):
    """Cancel a job and take its novel out of the queue. Chapters are kept (phase 0 bug 1,
    fixed); the stored counters are set as before, to the translated + audio_ready count."""
    d = deps(http)
    now = d.now()
    with d.store.session() as s:
        job = s.compat.job(job_id)
        if job is None:
            raise HTTPException(404, "Job not found")
        if job["status"] in ("completed", "failed"):
            raise HTTPException(400, f"Job already {job['status']}")
        novel_id = job["novel_id"]
        s.compat.update_job(job_id, status="cancelled", current_step="Cancelled by user", updated_at=now)
        if s.works.get_work(novel_id) is not None:
            dequeue(s, novel_id, now)
            counts = live_status_counts(s, novel_id)
            kept = counts["audio_ready"] + counts["translated"]
            s.compat.save_state(CompatWorkState(novel_id, kept, kept, None))
            s.works.touch_work(novel_id, now)
    d.wake()
    return {"status": "cancelled"}
