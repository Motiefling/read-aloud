"""Queue storage on SQLite: the user-visible order of works (``queue_order``) and one job
per section per stage (``jobs``). The rules (priority, lease expiry) live in core/queue;
this module only stores and fetches."""

from __future__ import annotations

import sqlite3

from ....base.ids import stable_id
from ....base.models import Job, QueueEntry
from ....base.vocab import STAGE_POOL, JobState, Pool, Stage


def _entry(r: sqlite3.Row) -> QueueEntry:
    return QueueEntry(work_id=r["work_id"], position=r["position"], paused=bool(r["paused"]),
                      requested_by=r["requested_by"], updated_at=r["updated_at"])


def job_from_row(r: sqlite3.Row) -> Job:
    return Job(id=r["id"], section_id=r["section_id"], stage=Stage(r["stage"]), pool=Pool(r["pool"]),
               state=JobState(r["state"]), input_hash=r["input_hash"], config_hash=r["config_hash"],
               created_at=r["created_at"], updated_at=r["updated_at"], render_key=r["render_key"],
               priority_hint=r["priority_hint"], attempts=r["attempts"], lease_id=r["lease_id"],
               leased_by=r["leased_by"], lease_expires_at=r["lease_expires_at"], last_error=r["last_error"])


class SqliteQueueRepository:
    def __init__(self, con: sqlite3.Connection) -> None:
        self.con = con

    # ---------------- queue order ----------------
    def entry(self, work_id: str) -> QueueEntry | None:
        r = self.con.execute("SELECT * FROM queue_order WHERE work_id = ?", (work_id,)).fetchone()
        return _entry(r) if r else None

    def entries(self) -> list[QueueEntry]:
        return [_entry(r) for r in self.con.execute("SELECT * FROM queue_order ORDER BY position")]

    def next_position(self) -> int:
        return self.con.execute("SELECT COALESCE(MAX(position), 0) + 1 FROM queue_order").fetchone()[0]

    def add(self, work_id: str, now: str, *, position: int | None = None, paused: bool = False,
            requested_by: str | None = None) -> QueueEntry:
        pos = position if position is not None else self.next_position()
        self.con.execute("INSERT INTO queue_order (work_id, position, paused, requested_by, updated_at) "
                         "VALUES (?, ?, ?, ?, ?)", (work_id, pos, int(paused), requested_by, now))
        return QueueEntry(work_id, pos, now, paused, requested_by)

    def remove(self, work_id: str) -> None:
        self.con.execute("DELETE FROM queue_order WHERE work_id = ?", (work_id,))

    def set_paused(self, work_id: str, paused: bool, now: str) -> None:
        self.con.execute("UPDATE queue_order SET paused = ?, updated_at = ? WHERE work_id = ?",
                         (int(paused), now, work_id))

    def set_positions(self, order: list[str], now: str) -> None:
        """Give the works in ``order`` positions 1..n. Positions are UNIQUE, so everything
        moves out of the way (negative) first."""
        self.con.execute("UPDATE queue_order SET position = -position - 1000000")
        for pos, work_id in enumerate(order, 1):
            self.con.execute("UPDATE queue_order SET position = ?, updated_at = ? WHERE work_id = ?",
                             (pos, now, work_id))
        if self.con.execute("SELECT COUNT(*) FROM queue_order WHERE position < 0").fetchone()[0]:
            raise ValueError("set_positions must list every queued work")

    # ---------------- jobs ----------------
    def job(self, job_id: str) -> Job | None:
        r = self.con.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
        return job_from_row(r) if r else None

    def jobs_for_section(self, section_id: str) -> list[Job]:
        return [job_from_row(r) for r in self.con.execute(
            "SELECT * FROM jobs WHERE section_id = ? ORDER BY created_at, id", (section_id,))]

    def enqueue(self, section_id: str, stage: Stage, now: str, *, render_key: str = "", input_hash: str,
                config_hash: str, priority_hint: int = 0) -> str:
        """Create (or reset to pending) the job for this section and stage. Older failed jobs
        of the section are superseded (cancelled), so a retry clears the error."""
        stage = Stage(stage)
        job_id = stable_id("job", section_id, stage.value, render_key)
        self.supersede_failures(section_id, now)
        self.con.execute(
            "INSERT INTO jobs (id, section_id, stage, render_key, pool, state, priority_hint, attempts, input_hash, "
            "config_hash, created_at, updated_at) VALUES (?, ?, ?, ?, ?, 'pending', ?, 0, ?, ?, ?, ?) "
            "ON CONFLICT(section_id, stage, render_key) DO UPDATE SET state = 'pending', attempts = 0, "
            "lease_id = NULL, leased_by = NULL, lease_expires_at = NULL, last_error = NULL, "
            "priority_hint = excluded.priority_hint, input_hash = excluded.input_hash, "
            "config_hash = excluded.config_hash, updated_at = excluded.updated_at",
            (job_id, section_id, stage.value, render_key, STAGE_POOL[stage].value, priority_hint, input_hash,
             config_hash, now, now))
        return job_id

    def supersede_failures(self, section_id: str, now: str) -> int:
        """A newer attempt replaces the section's failed jobs (they become cancelled)."""
        return self.con.execute("UPDATE jobs SET state = 'cancelled', updated_at = ? WHERE section_id = ? "
                                "AND state = 'failed'", (now, section_id)).rowcount

    def active_jobs(self, section_id: str) -> list[Job]:
        return [job_from_row(r) for r in self.con.execute(
            "SELECT * FROM jobs WHERE section_id = ? AND state IN ('pending', 'leased') ORDER BY stage", (section_id,))]

    def finish_active(self, section_id: str, state: JobState, now: str, *, stage: Stage | None = None,
                      error: str | None = None) -> int:
        """Move the section's active jobs (optionally of one stage) to done/failed/cancelled."""
        sql = ("UPDATE jobs SET state = ?, last_error = COALESCE(?, last_error), lease_id = NULL, "
               "leased_by = NULL, lease_expires_at = NULL, updated_at = ? "
               "WHERE section_id = ? AND state IN ('pending', 'leased')")
        args: list = [JobState(state).value, error, now, section_id]
        if stage is not None:
            sql += " AND stage = ?"
            args.append(Stage(stage).value)
        return self.con.execute(sql, args).rowcount

    def add_failed(self, section_id: str, stage: Stage, now: str, *, input_hash: str, config_hash: str,
                   error: str | None = None, render_key: str = "") -> None:
        """Record a failure for a section that had no active job."""
        stage = Stage(stage)
        self.con.execute(
            "INSERT INTO jobs (id, section_id, stage, render_key, pool, state, attempts, input_hash, config_hash, "
            "last_error, created_at, updated_at) VALUES (?, ?, ?, ?, ?, 'failed', 1, ?, ?, ?, ?, ?) "
            "ON CONFLICT(section_id, stage, render_key) DO UPDATE SET state = 'failed', "
            "last_error = excluded.last_error, updated_at = excluded.updated_at",
            (stable_id("job", section_id, stage.value, render_key), section_id, stage.value, render_key,
             STAGE_POOL[stage].value, input_hash, config_hash, error, now, now))

    def cancel_work(self, work_id: str, now: str) -> int:
        """Cancel the pending and leased jobs of a work. Sections are never deleted (bug 1)."""
        return self.con.execute(
            "UPDATE jobs SET state = 'cancelled', lease_id = NULL, leased_by = NULL, lease_expires_at = NULL, "
            "updated_at = ? WHERE state IN ('pending', 'leased') AND section_id IN "
            "(SELECT id FROM sections WHERE work_id = ?)", (now, work_id)).rowcount

    def release_all_leases(self, now: str) -> int:
        """Server restart: every leased job goes back to pending."""
        return self.con.execute("UPDATE jobs SET state = 'pending', lease_id = NULL, leased_by = NULL, "
                                "lease_expires_at = NULL, updated_at = ? WHERE state = 'leased'", (now,)).rowcount
