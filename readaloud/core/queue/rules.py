"""Pure queue rules.

Priority, computed at lease time so a reorder or pause applies to the very next lease:

1. ``priority_hint`` (higher first): a chapter somebody asked for by itself, and the first section of
   an uploaded work, so listening can start within a minute;
2. ``tier``: the next chapters of every listener before the rest of whole works (``ahead.py``);
3. works in queue order (``position``), paused works excluded;
4. within a work, by section ``ordinal``;
5. then earlier stages first, then oldest job.

Upload boost, second half: for an uploaded work, sections after the first don't start
translating until section 1 has audio (first-section-first).

Leases: an expired lease puts the job back to pending with one more attempt; after
``max_attempts`` it fails. A ``permanent`` failure fails at once; ``retryable`` and ``oom``
count as an attempt.
"""

from __future__ import annotations

from ...base.vocab import FailureKind, JobState, Stage, WorkKind
from ..ports.queue import Candidate

STAGE_RANK = {s: i for i, s in enumerate(Stage)}


def boost_for(kind: WorkKind, ordinal: int, *, asked: bool = False) -> int:
    """priority_hint to give a new job: a chapter that was ``asked`` for by itself and uploaded works' first
    section jump the queue."""
    return 1 if asked or (WorkKind(kind).is_upload and ordinal == 1) else 0


def eligible(c: Candidate) -> bool:
    if c.paused or (c.tier is None and c.priority_hint <= 0):
        return False
    if (WorkKind(c.work_kind).is_upload and c.ordinal > 1 and not c.first_section_done
            and c.stage is Stage.TRANSLATE):
        return False
    return True


def sort_key(c: Candidate) -> tuple:
    return (-c.priority_hint, 0 if c.priority_hint > 0 else c.tier, c.position, c.ordinal, STAGE_RANK[c.stage], c.created_at, c.job_id)


def pick(candidates: list[Candidate], limit: int) -> list[Candidate]:
    return sorted((c for c in candidates if eligible(c)), key=sort_key)[:max(0, limit)]


def on_expiry(attempts: int, max_attempts: int) -> tuple[JobState, int]:
    attempts += 1
    return (JobState.FAILED if attempts >= max_attempts else JobState.PENDING), attempts


def on_failure(kind: FailureKind, attempts: int, max_attempts: int) -> tuple[JobState, int]:
    attempts += 1
    if FailureKind(kind) is FailureKind.PERMANENT:
        return JobState.FAILED, attempts
    return (JobState.FAILED if attempts >= max_attempts else JobState.PENDING), attempts
