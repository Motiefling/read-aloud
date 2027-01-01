"""The acquire pool's to-do list (``acquire_requests``, migration 0005)."""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterable
from dataclasses import dataclass


@dataclass(frozen=True)
class AcquireRequest:
    work_id: str
    remaining: int | None
    start_url: str | None
    state: str
    fetched: int
    failures: int
    last_error: str | None
    compat_job_id: str | None
    start_number: int | None = None      # begin at this chapter; empty once the ones before it are listed (D49)


class SqliteAcquireRepository:
    def __init__(self, con: sqlite3.Connection) -> None:
        self.con = con

    def request(self, work_id: str, *, remaining: int | None, start_url: str | None, requested_by: str | None,
                now: str, compat_job_id: str | None = None, start_number: int | None = None) -> None:
        """Ask for (more) chapters of a work; replaces an unfinished request for the same work.
        A ``start_number`` that is still waiting for the site's list stays, unless there is another."""
        self.con.execute(
            "INSERT INTO acquire_requests (work_id, remaining, start_url, requested_by, state, fetched, failures, "
            "last_error, compat_job_id, start_number, created_at, updated_at) VALUES (?, ?, ?, ?, 'pending', 0, 0, NULL, ?, ?, ?, ?) "
            "ON CONFLICT(work_id) DO UPDATE SET remaining = excluded.remaining, start_url = excluded.start_url, "
            "requested_by = excluded.requested_by, state = 'pending', fetched = 0, failures = 0, last_error = NULL, "
            "compat_job_id = excluded.compat_job_id, start_number = COALESCE(excluded.start_number, acquire_requests.start_number), updated_at = excluded.updated_at",
            (work_id, remaining, start_url, requested_by, compat_job_id, start_number, now, now))

    def next_pending(self, not_now: Iterable[str] = ()) -> AcquireRequest | None:
        """``not_now``: works to leave out."""
        r = self.con.execute("SELECT * FROM acquire_requests WHERE state = 'pending' "
                             "AND work_id NOT IN (SELECT value FROM json_each(?)) ORDER BY updated_at, work_id "
                             "LIMIT 1", (json.dumps(list(not_now)),)).fetchone()
        return self._row(r) if r else None

    def get(self, work_id: str) -> AcquireRequest | None:
        r = self.con.execute("SELECT * FROM acquire_requests WHERE work_id = ?", (work_id,)).fetchone()
        return self._row(r) if r else None

    def fetched_one(self, work_id: str, now: str) -> None:
        self.con.execute("UPDATE acquire_requests SET fetched = fetched + 1, failures = 0, last_error = NULL, "
                         "remaining = CASE WHEN remaining IS NULL THEN NULL ELSE remaining - 1 END, updated_at = ? "
                         "WHERE work_id = ?", (now, work_id))

    def listed(self, work_id: str, start_url: str | None, now: str) -> None:
        """The chapters before the start are stored: go on from there."""
        self.con.execute("UPDATE acquire_requests SET start_number = NULL, start_url = ?, failures = 0, updated_at = ? "
                         "WHERE work_id = ?", (start_url, now, work_id))

    def finish(self, work_id: str, state: str, now: str, error: str | None = None) -> None:
        self.con.execute("UPDATE acquire_requests SET state = ?, last_error = ?, updated_at = ? WHERE work_id = ?",
                         (state, error, now, work_id))

    def problems(self, work_id: str | None = None) -> dict[str, str]:
        """Work id -> why the site doesn't give it (yet), for the people who want it. What went wrong in attempts is for the log."""
        return {r["work_id"]: r["last_error"] for r in self.con.execute(
            "SELECT work_id, last_error FROM acquire_requests WHERE state != 'done' AND failures = 0 AND last_error IS NOT NULL "
            "AND (? IS NULL OR work_id = ?)", (work_id, work_id))}

    def problem(self, work_id: str) -> str | None:
        return self.problems(work_id).get(work_id)

    def waits(self, work_id: str, why: str) -> None:
        self.con.execute("UPDATE acquire_requests SET last_error = ?, failures = 0 WHERE work_id = ?", (why, work_id))

    def forget_failures(self, work_id: str) -> None:
        self.con.execute("UPDATE acquire_requests SET failures = 0 WHERE work_id = ?", (work_id,))

    def failed_attempt(self, work_id: str, error: str, now: str) -> int:
        self.con.execute("UPDATE acquire_requests SET failures = failures + 1, last_error = ?, updated_at = ? "
                         "WHERE work_id = ?", (error, now, work_id))
        return self.con.execute("SELECT failures FROM acquire_requests WHERE work_id = ?", (work_id,)).fetchone()[0]

    @staticmethod
    def _row(r) -> AcquireRequest:
        return AcquireRequest(r["work_id"], r["remaining"], r["start_url"], r["state"], r["fetched"], r["failures"],
                              r["last_error"], r["compat_job_id"], r["start_number"])
