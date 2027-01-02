"""Leasing, heartbeats, completion and failure, applying ``rules`` through a ``JobStore``."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import Collection

from ...base.clock import Clock, format_ts, parse_ts
from ...base.ids import new_id
from ...base.models import Job
from ...base.vocab import FailureKind, JobState, Pool
from ..ports.queue import JobStore
from . import rules


@dataclass(frozen=True, slots=True)
class LeaseGrant:
    lease_id: str
    job_id: str
    expires_at: str
    candidate: rules.Candidate


class LeaseProblem(Exception):
    """A result or heartbeat for a lease that is no longer valid (expired or superseded)."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


class QueueService:
    def __init__(self, store: JobStore, clock: Clock, *, lease_seconds: dict[str, int], max_attempts: int = 3) -> None:
        self.store = store
        self.clock = clock
        self.lease_seconds = lease_seconds
        self.max_attempts = max_attempts

    def _now(self) -> tuple[str, "object"]:
        now = self.clock.now()
        return format_ts(now), now

    def expire(self) -> int:
        """Return crashed workers' jobs to the queue (called on every lease request, so no
        separate sweeper is needed)."""
        now_s, _ = self._now()
        n = 0
        for job in self.store.expired_leases(now_s):
            state, attempts = rules.on_expiry(job.attempts, self.max_attempts)
            self.store.set_state(job.id, state, attempts, now_s,
                                 error=f"lease expired ({attempts} of {self.max_attempts} attempts)")
            n += 1
        return n

    def anything_to_lease(self, pool: Pool, without: Collection[str] = ()) -> bool:
        """Changes nothing, so a waiting worker can ask often without the write lock. ``without``: voice presets the
        worker can't narrate."""
        return bool(self.store.expired_leases(self._now()[0])
                    or rules.pick(self.store.lease_candidates(Pool(pool), 1, without), 1))

    def lease(self, pool: Pool, worker_id: str, limit: int, without: Collection[str] = ()) -> list[LeaseGrant]:
        self.expire()
        now_s, now = self._now()
        expires = format_ts(now + timedelta(seconds=self.lease_seconds[Pool(pool).value]))
        grants = []
        for c in rules.pick(self.store.lease_candidates(Pool(pool), limit, without), limit):
            lease_id = new_id()
            self.store.mark_leased(c.job_id, lease_id, worker_id, expires, now_s)
            grants.append(LeaseGrant(lease_id, c.job_id, expires, c))
        return grants

    def give_back(self, lease_ids: list[str]) -> None:
        """Undo leases that never reached the worker. It costs the jobs no attempt."""
        for lease_id in lease_ids:
            job = self.store.job_by_lease(lease_id)
            if job is not None and job.state is JobState.LEASED:
                self.store.set_state(job.id, JobState.PENDING, job.attempts, self._now()[0])

    def _valid(self, lease_id: str) -> Job:
        job = self.store.job_by_lease(lease_id)
        if job is None or job.state is not JobState.LEASED:
            raise LeaseProblem("superseded")
        if job.lease_expires_at is not None and parse_ts(job.lease_expires_at) <= self.clock.now():
            raise LeaseProblem("lease expired")
        return job

    def heartbeat(self, lease_ids: list[str]) -> list[str]:
        """Extend still-valid leases; returns the ones extended."""
        now_s, now = self._now()
        ok = []
        for lease_id in lease_ids:
            try:
                job = self._valid(lease_id)
            except LeaseProblem:
                continue
            seconds = self.lease_seconds[job.pool.value]
            self.store.extend_lease(lease_id, format_ts(now + timedelta(seconds=seconds)), now_s)
            ok.append(lease_id)
        return ok

    def complete(self, lease_id: str) -> Job:
        job = self._valid(lease_id)
        self.store.set_state(job.id, JobState.DONE, job.attempts, self._now()[0])
        return job

    def fail(self, lease_id: str, kind: FailureKind, message: str) -> tuple[Job, JobState]:
        job = self._valid(lease_id)
        state, attempts = rules.on_failure(kind, job.attempts, self.max_attempts)
        self.store.set_state(job.id, state, attempts, self._now()[0], error=f"{FailureKind(kind).value}: {message}")
        return job, state
