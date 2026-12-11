"""Transitional storage for old-API-only state (the ``compat_*`` tables). Used only by the
compatibility layer; deleted with those tables at cutover. No port: nothing in the core may
depend on it."""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class CompatWorkState:
    work_id: str
    total_chapters: int = 0
    processed_chapters: int = 0
    queue_activity: str | None = None    # 'active' / 'scraping' / None


JOB_COLUMNS = ("id", "novel_id", "job_type", "status", "progress_percent", "current_step", "error_message",
               "created_at", "updated_at")


class CompatStore:
    def __init__(self, con: sqlite3.Connection) -> None:
        self.con = con

    # ---------------- work state ----------------
    def state(self, work_id: str) -> CompatWorkState:
        r = self.con.execute("SELECT * FROM compat_work_state WHERE work_id = ?", (work_id,)).fetchone()
        return CompatWorkState(work_id, r["total_chapters"], r["processed_chapters"], r["queue_activity"]) if r \
            else CompatWorkState(work_id)

    def states(self) -> dict[str, CompatWorkState]:
        return {r["work_id"]: CompatWorkState(r["work_id"], r["total_chapters"], r["processed_chapters"],
                                              r["queue_activity"])
                for r in self.con.execute("SELECT * FROM compat_work_state")}

    def save_state(self, s: CompatWorkState) -> None:
        self.con.execute("INSERT INTO compat_work_state (work_id, total_chapters, processed_chapters, queue_activity) "
                         "VALUES (?, ?, ?, ?) ON CONFLICT(work_id) DO UPDATE SET total_chapters = excluded.total_chapters, "
                         "processed_chapters = excluded.processed_chapters, queue_activity = excluded.queue_activity",
                         (s.work_id, s.total_chapters, s.processed_chapters, s.queue_activity))

    def clear_activity(self, activity: str) -> int:
        return self.con.execute("UPDATE compat_work_state SET queue_activity = NULL WHERE queue_activity = ?",
                                (activity,)).rowcount

    # ---------------- whole-novel jobs ----------------
    def jobs(self) -> list[dict]:
        return [dict(r) for r in self.con.execute(
            f"SELECT {', '.join(JOB_COLUMNS)} FROM compat_jobs ORDER BY created_at DESC, rowid")]

    def job(self, job_id: str) -> dict | None:
        r = self.con.execute(f"SELECT {', '.join(JOB_COLUMNS)} FROM compat_jobs WHERE id = ?", (job_id,)).fetchone()
        return dict(r) if r else None

    def add_job(self, job: dict) -> None:
        cols = [c for c in JOB_COLUMNS if c in job]
        self.con.execute(f"INSERT INTO compat_jobs ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))})",
                         tuple(job[c] for c in cols))

    def update_job(self, job_id: str, **fields) -> int:
        if not fields:
            return 0
        bad = set(fields) - set(JOB_COLUMNS)
        if bad:
            raise ValueError(f"unknown job fields {bad}")
        sets = ", ".join(f"{k} = ?" for k in fields)
        return self.con.execute(f"UPDATE compat_jobs SET {sets} WHERE id = ?", (*fields.values(), job_id)).rowcount

    def update_jobs_where(self, novel_id: str, statuses: tuple[str, ...], job_type: str | None = None,
                          **fields) -> int:
        sets = ", ".join(f"{k} = ?" for k in fields)
        sql = f"UPDATE compat_jobs SET {sets} WHERE novel_id = ? AND status IN ({', '.join('?' * len(statuses))})"
        args = [*fields.values(), novel_id, *statuses]
        if job_type:
            sql += " AND job_type = ?"
            args.append(job_type)
        return self.con.execute(sql, args).rowcount

    def interrupt_running(self, step: str, now: str) -> int:
        return self.con.execute("UPDATE compat_jobs SET status = 'interrupted', current_step = ?, updated_at = ? "
                                "WHERE status IN ('queued', 'running')", (step, now)).rowcount

    def active_job(self, novel_id: str, job_type: str) -> dict | None:
        r = self.con.execute(f"SELECT {', '.join(JOB_COLUMNS)} FROM compat_jobs WHERE novel_id = ? AND job_type = ? "
                             "AND status IN ('queued', 'running') ORDER BY created_at DESC, rowid DESC LIMIT 1",
                             (novel_id, job_type)).fetchone()
        return dict(r) if r else None

    def delete_job(self, job_id: str) -> None:
        self.con.execute("DELETE FROM compat_jobs WHERE id = ?", (job_id,))

    def delete_jobs_of(self, novel_id: str) -> None:
        self.con.execute("DELETE FROM compat_jobs WHERE novel_id = ?", (novel_id,))

    # ---------------- settings ----------------
    def setting(self, key: str) -> str | None:
        r = self.con.execute("SELECT value FROM compat_settings WHERE key = ?", (key,)).fetchone()
        return r[0] if r else None

    def set_setting(self, key: str, value: str) -> None:
        self.con.execute("INSERT INTO compat_settings (key, value) VALUES (?, ?) "
                         "ON CONFLICT(key) DO UPDATE SET value = excluded.value", (key, value))

    # ---------------- the old worker's lease query ----------------
    def next_section_for_old_worker(self) -> sqlite3.Row | None:
        """The old ``/internal/work/next`` choice: in queue order, then chapter number, the
        first section with a pending or leased translate/render job, skipping paused works
        and works still being scraped."""
        return self.con.execute(
            "SELECT s.*, j.stage AS job_stage FROM jobs j JOIN sections s ON s.id = j.section_id "
            "JOIN queue_order q ON q.work_id = s.work_id LEFT JOIN compat_work_state c ON c.work_id = s.work_id "
            "WHERE j.state IN ('pending', 'leased') AND j.stage IN ('translate', 'render') AND q.paused = 0 "
            "AND COALESCE(c.queue_activity, '') != 'scraping' AND s.removed_at IS NULL "
            "ORDER BY q.position, s.number, s.ordinal LIMIT 1").fetchone()
