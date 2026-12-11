"""Helpers shared by the compat routers: dependencies, old-shaped rows, queueing.

Old-vocabulary fields (novel/chapter ``status``, ``queue_status``) are derived from the new
state by ``core.legacy.status``; counters come from the transitional compat store.
"""

from __future__ import annotations

import asyncio
import logging
from collections import Counter

from fastapi import Request

from .....adapters.persistence.sqlite import Session
from .....adapters.persistence.sqlite.compat_store import CompatWorkState
from .....adapters.persistence.sqlite.legacy_view import legacy_path_of
from .....base.ids import legacy_hash, unwrap_legacy_hash
from .....base.vocab import JobState, Stage
from .....core.legacy.status import chapter_status, novel_status, queue_status
from .....core.rules.replacements import hash_rules
from ...deps import ServerDeps

log = logging.getLogger(__name__)
TAGS_OWNER = "tags_owner"


def deps(request: Request) -> ServerDeps:
    return request.app.state.deps


def user_id(request: Request) -> str:
    return deps(request).identity.user_for(request.headers)


def fire_background(coro) -> None:
    """Launch a coroutine in the background with exception logging (as the old app did)."""
    async def _wrapper():
        try:
            await coro
        except Exception:
            log.exception("Background task failed")
    asyncio.create_task(_wrapper())


# ---------------- novels ----------------

def tags_owner(s: Session, fallback: str | None = None) -> str | None:
    """The user whose library entries carry the old API's shared tags (phase 0 bug 13, kept)."""
    owner = s.compat.setting(TAGS_OWNER)
    if owner is None and fallback is not None:
        s.compat.set_setting(TAGS_OWNER, fallback)
        owner = fallback
    return owner


def novel_rows(s: Session, work_id: str | None = None) -> list[dict]:
    works = [s.works.get_work(work_id)] if work_id else s.works.list_works()
    works = [w for w in works if w is not None]
    facts = s.works.work_facts(work_id)
    states = s.compat.states()
    queue = {e.work_id: e for e in s.queue.entries()}
    owner = tags_owner(s)
    tags = s.library.tags_by_work(owner) if owner else {}
    out = []
    for w in works:
        f, st, q = facts[w.id], states.get(w.id, CompatWorkState(w.id)), queue.get(w.id)
        sources = s.works.sources(w.id)
        out.append({
            "id": w.id, "title": w.title, "source_url": sources[0].added_url if sources else "",
            "cover_image_path": legacy_path_of(w.cover_key), "total_chapters": st.total_chapters,
            "processed_chapters": st.processed_chapters, "status": novel_status(f),
            "queue_position": q.position if q else None, "queue_status": queue_status(f),
            "created_at": w.created_at, "updated_at": w.updated_at, "tags": tags.get(w.id, []),
        })
    out.sort(key=lambda r: r["created_at"] or "", reverse=True)
    return out


# ---------------- chapters ----------------

def current_hashes(s: Session, work_id: str) -> tuple[str, str]:
    pre = [(r.find_text, r.replace_text) for r in s.rules.rules_for(Stage.TRANSLATE, work_id)]
    post = [(r.find_text, r.replace_text) for r in s.rules.rules_for(Stage.SPEECH_PREP, work_id)]
    return hash_rules(pre), hash_rules(post)


def chapter_rows(s: Session, work_id: str, number: int | None = None) -> list[dict]:
    if number is not None:
        one = s.works.section_by_number(work_id, number)
        if one is None:
            return []
        sections = [one]
        facts = s.works.section_facts(section_id=one.id)
        r = s.works.latest_render(one.id)
        renders = {one.id: r} if r else {}
        hashes = {(one.id, st): rec.input_hash for st in (Stage.TRANSLATE, Stage.SPEECH_PREP)
                  if (rec := s.works.stage_record(one.id, st)) is not None}
    else:
        sections = s.works.sections(work_id)
        if not sections:
            return []
        facts = s.works.section_facts(work_id=work_id)
        renders = s.works.latest_renders(work_id)
        hashes = s.works.input_hashes(work_id, (Stage.TRANSLATE, Stage.SPEECH_PREP))
    pre_now, post_now = current_hashes(s, work_id)
    out = []
    for sec in sorted(sections, key=lambda x: (x.number is None, x.number, x.ordinal)):
        r = renders.get(sec.id)
        stored_pre = unwrap_legacy_hash(hashes.get((sec.id, Stage.TRANSLATE)))
        stored_post = unwrap_legacy_hash(hashes.get((sec.id, Stage.SPEECH_PREP)))
        out.append({
            "id": sec.id, "novel_id": work_id, "chapter_number": sec.number, "title": sec.title,
            "title_english": sec.title_translated, "status": chapter_status(facts[sec.id]),
            "audio_duration_seconds": r.duration_s if r else None,
            "audio_file_size_bytes": r.bytes if r else None,
            "translation_stale": bool(stored_pre) and stored_pre != pre_now,
            "audio_stale": bool(stored_post) and stored_post != post_now,
        })
    return out


def section_status(s: Session, section_id: str) -> str:
    return chapter_status(s.works.section_facts(section_id=section_id)[section_id])


def live_status_counts(s: Session, work_id: str) -> Counter:
    return status_counts_by_work(s, [work_id])[work_id]


def status_counts_by_work(s: Session, work_ids: list[str]) -> dict[str, Counter]:
    """Old-vocabulary chapter status counts of the live sections of each work (one query)."""
    return {w: Counter(chapter_status(f) for f in facts) for w, facts in s.works.facts_by_work(work_ids).items()}


# ---------------- queueing ----------------

def input_hash(s: Session, section_id: str, stage: Stage) -> str:
    rec = s.works.stage_record(section_id, stage)
    return rec.input_hash if rec else legacy_hash(None)


def enqueue_translate(s: Session, section_id: str, now: str) -> None:
    s.queue.finish_active(section_id, JobState.CANCELLED, now)
    s.queue.enqueue(section_id, Stage.TRANSLATE, now, input_hash=input_hash(s, section_id, Stage.TRANSLATE),
                    config_hash=legacy_hash(None))


def enqueue_render(s: Session, d: ServerDeps, section_id: str, now: str) -> None:
    preset = d.render_preset()
    s.works.ensure_preset(preset, now)
    s.queue.finish_active(section_id, JobState.CANCELLED, now)
    s.queue.enqueue(section_id, Stage.RENDER, now, render_key=preset.hash,
                    input_hash=input_hash(s, section_id, Stage.SPEECH_PREP), config_hash=legacy_hash(None))


def enqueue_eligible(s: Session, d: ServerDeps, work_id: str, now: str) -> None:
    """Give every section of a newly queued work the job its old status implies: 'scraped'
    -> translate, 'translated' -> render. Errors stay errors until retried (as before)."""
    facts = s.works.section_facts(work_id=work_id)
    for sec in s.works.sections(work_id):
        f = facts[sec.id]
        if f.active_stage or f.has_failed_job:
            continue
        status = chapter_status(f)
        if status == "scraped":
            enqueue_translate(s, sec.id, now)
        elif status == "translated":
            enqueue_render(s, d, sec.id, now)


def ensure_queued(s: Session, d: ServerDeps, work_id: str, now: str) -> int | None:
    """Put the work at the end of the queue if it isn't queued. Returns the new position,
    or None if it was already queued."""
    if s.queue.entry(work_id) is not None:
        return None
    entry = s.queue.add(work_id, now)
    enqueue_eligible(s, d, work_id, now)
    return entry.position


def set_activity(s: Session, work_id: str, activity: str | None, *, unpause: bool = False, now: str) -> None:
    st = s.compat.state(work_id)
    s.compat.save_state(CompatWorkState(work_id, st.total_chapters, st.processed_chapters, activity))
    if unpause and s.queue.entry(work_id) is not None:
        s.queue.set_paused(work_id, False, now)


def dequeue(s: Session, work_id: str, now: str) -> None:
    """Take a work out of the queue: pending/leased jobs are cancelled; sections are never
    deleted (phase 0 bug 1, fixed)."""
    s.queue.remove(work_id)
    set_activity(s, work_id, None, now=now)
    s.queue.cancel_work(work_id, now)
