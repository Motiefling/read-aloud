"""The old /internal routes the current GPU worker uses (unversioned). Kept until the worker
moves to /internal/v1 (step 11) and is cut over (step 14). No auth: tailnet only."""

from __future__ import annotations

from dataclasses import replace
from typing import Any

from fastapi import APIRouter, HTTPException, Request

from .....adapters.persistence.sqlite.compat_store import CompatWorkState
from .....base.ids import legacy_hash, new_id
from .....base.models import Render, StageRecord
from .....base.vocab import Alignment, JobState, Stage, StageState
from .....core.rules.replacements import hash_rules
from ...narration import main_narration
from .common import (deps, dequeue, enqueue_render, ensure_queued, input_hash, live_status_counts,
                     section_status, set_activity)
from .replacements import stage_or_404
from .schemas import ChapterAudioReadyUpdate, ChapterTranslatedUpdate, JobUpdate, NovelTitleUpdate

router = APIRouter()


def _text_key(work_id: str, number: int | None, lang: str) -> str | None:
    return f"legacy/novels/{work_id}/chapter_{number:04d}.{lang}.txt" if number is not None else None


@router.get("/work/next")
def get_next_work(http: Request) -> dict[str, Any] | None:
    """Hand the old worker the next chapter: queue order, then chapter number. Returns 200
    with null when idle (phase 0 bug 9, kept)."""
    d = deps(http)
    now = d.now()
    with d.store.session() as s:
        row = s.compat.next_section_for_old_worker()
        if row is None:
            return None
        work_id = row["work_id"]
        set_activity(s, work_id, "active", now=now)
        s.works.touch_work(work_id, now)
        job = s.compat.active_job(work_id, "processing")
        if job:
            job_id = job["id"]
        else:
            job_id = new_id()
            s.compat.add_job({"id": job_id, "novel_id": work_id, "job_type": "processing", "status": "running",
                              "progress_percent": 0, "current_step": "Processing", "created_at": now, "updated_at": now})
        counts = live_status_counts(s, work_id)
        work = s.works.get_work(work_id)
        sources = s.works.sources(work_id)
        url = sources[0].added_url if sources else None
        return {
            "chapter": {"id": row["id"], "novel_id": work_id, "chapter_number": row["number"], "title": row["title"],
                        "source_url": row["source_ref"], "status": section_status(s, row["id"])},
            "novel": {"id": work_id, "title": work.title, "source_url": url},
            "job_id": job_id,
            "progress": {"ready": counts["audio_ready"], "total": sum(counts.values())},
        }


@router.patch("/novels/{novel_id}/title")
def update_novel_title(novel_id: str, update: NovelTitleUpdate, http: Request):
    d = deps(http)
    with d.store.session() as s:
        w = s.works.get_work(novel_id)
        if w is None:
            raise HTTPException(404, "Novel not found")
        s.works.save_work(replace(w, title=update.title, updated_at=d.now()))
    return {"status": "ok"}


@router.patch("/chapters/{chapter_id}/translated")
def mark_chapter_translated(chapter_id: str, update: ChapterTranslatedUpdate, http: Request):
    """Translate done (the worker wrote the .en.txt); the chapter now waits for audio."""
    d = deps(http)
    now = d.now()
    with d.store.session() as s:
        sec = s.works.section(chapter_id)
        if sec is None:
            raise HTTPException(404, "Chapter not found")
        s.works.set_translated_title(sec.id, update.title_english)
        old = s.works.stage_record(sec.id, Stage.TRANSLATE)
        inp = legacy_hash(update.pre_replacements_hash) if update.pre_replacements_hash else (
            old.input_hash if old else legacy_hash(None))
        s.works.record_stage(StageRecord(section_id=sec.id, stage=Stage.TRANSLATE, state=StageState.DONE,
                                         input_hash=inp, config_hash=legacy_hash(None), updated_at=now,
                                         output_key=_text_key(sec.work_id, sec.number, "en"),
                                         detail={"alignment": "none", "legacy": True}))
        s.queue.finish_active(sec.id, JobState.DONE, now, stage=Stage.TRANSLATE)
        enqueue_render(s, d, sec.id, now)
    return {"status": "ok"}


@router.patch("/chapters/{chapter_id}/audio-ready")
def mark_chapter_audio_ready(chapter_id: str, update: ChapterAudioReadyUpdate, http: Request):
    """Audio done: record the render, recount, and finish the novel if nothing is left."""
    d = deps(http)
    now = d.now()
    with d.store.session() as s:
        sec = s.works.section(chapter_id)
        if sec is None:
            raise HTTPException(404, "Chapter not found")
        work_id = sec.work_id
        render_jobs = [j for j in s.queue.active_jobs(sec.id) if j.stage is Stage.RENDER]
        preset_hash = render_jobs[0].render_key if render_jobs else main_narration(s, d, s.works.get_work(work_id), now)
        old = s.works.stage_record(sec.id, Stage.SPEECH_PREP)
        inp = legacy_hash(update.post_replacements_hash) if update.post_replacements_hash else (
            old.input_hash if old else legacy_hash(None))
        s.works.record_stage(StageRecord(section_id=sec.id, stage=Stage.SPEECH_PREP, state=StageState.DONE,
                                         input_hash=inp, config_hash=legacy_hash(None), updated_at=now,
                                         output_key=_text_key(work_id, sec.number, "en"), detail={"legacy": True}))
        s.works.save_render(Render(section_id=sec.id, preset_hash=preset_hash, input_hash=inp,
                                   audio_key="legacy/" + update.audio_path, duration_s=update.duration_seconds,
                                   bytes=update.file_size_bytes, alignment=Alignment.NONE, created_at=now))
        s.queue.finish_active(sec.id, JobState.DONE, now)
        s.queue.supersede_failures(sec.id, now)
        counts = live_status_counts(s, work_id)
        ready = counts["audio_ready"]
        st = s.compat.state(work_id)
        s.compat.save_state(CompatWorkState(work_id, st.total_chapters, ready, st.queue_activity))
        s.works.touch_work(work_id, now)
        completed = counts["scraped"] + counts["translated"] == 0
        if completed:
            dequeue(s, work_id, now)
            s.compat.save_state(CompatWorkState(work_id, sum(counts.values()), ready, None))
            s.compat.update_jobs_where(work_id, ("queued", "running"), job_type="processing", status="completed",
                                       current_step="Done", progress_percent=100, updated_at=now)
    return {"status": "ok", "novel_completed": completed, "processed_chapters": ready}


@router.patch("/chapters/{chapter_id}/error")
def mark_chapter_error(chapter_id: str, http: Request):
    d = deps(http)
    now = d.now()
    with d.store.session() as s:
        sec = s.works.section(chapter_id)
        if sec is None:
            raise HTTPException(404, "Chapter not found")
        if not s.queue.finish_active(sec.id, JobState.FAILED, now, error="reported by the worker"):
            s.queue.add_failed(sec.id, Stage.TRANSLATE, now, input_hash=input_hash(s, sec.id, Stage.TRANSLATE),
                               config_hash=legacy_hash(None), error="reported by the worker")
    return {"status": "ok"}


@router.patch("/jobs/{job_id}")
def update_job(job_id: str, update: JobUpdate, http: Request):
    """Update a whole-novel job. Any status string is accepted (phase 0 bug 14, kept)."""
    fields = update.model_dump(exclude_none=True)
    if not fields:
        return {"status": "noop"}
    d = deps(http)
    with d.store.session() as s:
        if not s.compat.update_job(job_id, **fields, updated_at=d.now()):
            raise HTTPException(404, "Job not found")
    return {"status": "ok"}


@router.post("/queue/wake")
def wake_queue(http: Request):
    deps(http).wake()
    return {"status": "ok"}


@router.get("/novels/{novel_id}/replacements/{kind}")
def worker_get_replacements(novel_id: str, kind: str, http: Request):
    stage = stage_or_404(kind)
    with deps(http).store.reading() as s:
        rules = [(r.find_text, r.replace_text or "") for r in s.rules.rules_in_creation_order(stage, novel_id)]
    return {"rules": [{"find_text": f, "replace_text": r} for f, r in rules], "hash": hash_rules(rules)}


@router.post("/chapters/{chapter_id}/reset-for-tts")
def reset_chapter_for_tts(chapter_id: str, http: Request):
    d = deps(http)
    now = d.now()
    with d.store.session() as s:
        sec = s.works.section(chapter_id)
        if sec is None:
            raise HTTPException(404, "Chapter not found")
        status = section_status(s, sec.id)
        if status not in ("audio_ready", "translated", "error"):
            raise HTTPException(400, f"Chapter is {status}, can only re-TTS translated/audio_ready/error")
        enqueue_render(s, d, sec.id, now)
        if ensure_queued(s, d, sec.work_id, now) is not None:
            s.works.touch_work(sec.work_id, now)
    d.wake()
    return {"status": "ok"}
