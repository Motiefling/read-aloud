"""The work queue: the user-visible order of works, and one job per section per stage."""

from __future__ import annotations

from dataclasses import dataclass

from ..vocab import JobState, Pool, Stage


@dataclass(frozen=True, slots=True)
class QueueEntry:
    work_id: str
    position: int
    updated_at: str
    paused: bool = False
    requested_by: str | None = None


@dataclass(frozen=True, slots=True)
class Job:
    id: str
    section_id: str
    stage: Stage
    pool: Pool
    state: JobState
    input_hash: str
    config_hash: str
    created_at: str
    updated_at: str
    render_key: str = ""          # '' for non-render jobs (NULL would defeat UNIQUE)
    priority_hint: int = 0
    attempts: int = 0
    lease_id: str | None = None
    leased_by: str | None = None
    lease_expires_at: str | None = None
    last_error: str | None = None
