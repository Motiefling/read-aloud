"""Job storage as the queue service sees it. The rules live in core/queue; this port only
fetches candidates and stores outcomes."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Collection, Protocol

from ...base.models import Job
from ...base.vocab import JobState, Pool, Stage, WorkKind


@dataclass(frozen=True, slots=True)
class Candidate:
    """A pending job with what the rules need to know about its work and section."""
    job_id: str
    section_id: str
    work_id: str
    stage: Stage
    attempts: int
    created_at: str
    position: int
    paused: bool
    work_kind: WorkKind
    ordinal: int
    first_section_done: bool    # or nobody wants it
    priority_hint: int = 0
    tier: int | None = 1        # core.queue.ahead: when it is due; None = not until a listener gets near


class JobStore(Protocol):
    def lease_candidates(self, pool: Pool, limit: int, without: Collection[str] = ()) -> list[Candidate]:
        """Pending jobs of works in the queue, without those of sections that everybody with the work on their shelf removed
        (D56). May leave out jobs that ``core.queue.rules.pick`` would
        not put in the first ``limit``: a queue holds tens of thousands, and this runs for every lease.
        ``without``: voice presets (render keys) whose jobs are left out."""
        ...
    def expired_leases(self, now: str) -> list[Job]: ...
    def mark_leased(self, job_id: str, lease_id: str, worker_id: str, expires_at: str, now: str) -> None: ...
    def extend_lease(self, lease_id: str, expires_at: str, now: str) -> None: ...
    def job_by_lease(self, lease_id: str) -> Job | None: ...
    def set_state(self, job_id: str, state: JobState, attempts: int, now: str, *, error: str | None = None) -> None: ...
