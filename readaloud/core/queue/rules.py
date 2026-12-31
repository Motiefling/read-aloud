"""Pure queue rules.

Priority, computed at lease time so a reorder or pause applies to the very next lease:

1. ``priority_hint`` (higher first): the upload boost puts an uploaded work's first section
   ahead of everything, so listening can start within a minute;
2. works in queue order (``position``), paused works excluded;
3. within a work, by section ``ordinal``;
4. then earlier stages first, then oldest job.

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


def boost_for(kind: WorkKind, ordinal: int) -> int:
    """priority_hint to give a new job: uploaded works' first section jumps the queue."""
    return 1 if may_jump(kind) and ordinal == 1 else 0


def may_jump(kind: WorkKind) -> bool:
    """Only works like this can have jobs with a ``priority_hint``, so a store needn't look at the others."""
    return WorkKind(kind).is_upload


def eligible(c: Candidate) -> bool:
    if c.paused:
        return False
    if (WorkKind(c.work_kind).is_upload and c.ordinal > 1 and not c.first_section_done
            and c.stage is Stage.TRANSLATE):
        return False
    return True


def sort_key(c: Candidate) -> tuple:
    return (-c.priority_hint, c.position, c.ordinal, STAGE_RANK[c.stage], c.created_at, c.job_id)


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
