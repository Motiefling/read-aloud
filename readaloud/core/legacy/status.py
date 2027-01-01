"""The old API's chapter and novel ``status`` strings, derived from the new state.

The old app stored these and let them drift (phase 0 bugs 2 and 5). Now they are computed,
so a novel can't be ``completed`` while it is still queued.

Chapter status, first rule that matches:

1. an active (pending/leased) translate job        -> 'scraped'   (waiting to be translated)
2. an active acquire job                            -> 'pending'   (waiting to be fetched)
3. an active job of any later stage                 -> 'translated' (waiting for audio)
4. a failed job                                     -> 'error'
5. a render exists                                  -> 'audio_ready'
6. translate done, or skipped (already English)    -> 'translated'
7. acquire done                                     -> 'scraped'
8. otherwise                                        -> 'pending'   (known, not fetched yet)

Novel status: in the queue -> 'processing' if a worker is on it, else 'pending'; out of
the queue -> 'failed' if acquiring the work failed, 'completed' if any section has audio,
else 'pending'.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import NamedTuple


class SectionFacts(NamedTuple):
    """A NamedTuple, not a dataclass: status lists build ~100k of these per request."""
    active_stage: str | None      # stage of a pending/leased job, translate preferred
    has_failed_job: bool
    has_render: bool
    translate_state: str | None   # stage_records.state for translate
    acquired: bool


def chapter_status(f: SectionFacts) -> str:
    if f.active_stage == "translate":
        return "scraped"
    if f.active_stage == "acquire":
        return "pending"
    if f.active_stage is not None:
        return "translated"
    if f.has_failed_job:
        return "error"
    if f.has_render:
        return "audio_ready"
    if f.translate_state in ("done", "skipped"):
        return "translated"
    if f.acquired:
        return "scraped"
    return "pending"


@dataclass(frozen=True, slots=True)
class WorkFacts:
    queued: bool
    paused: bool
    activity: str | None          # 'active' / 'scraping' / None (compat_work_state)
    acquire_failed: bool
    has_audio: bool


def novel_status(f: WorkFacts) -> str:
    if f.queued:
        return "processing" if (f.activity == "active" and not f.paused) else "pending"
    if f.acquire_failed:
        return "failed"
    return "completed" if f.has_audio else "pending"


def queue_status(f: WorkFacts) -> str | None:
    if not f.queued:
        return None
    if f.paused:
        return "paused"
    return f.activity or "queued"
