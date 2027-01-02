"""Queue storage on SQLite: the user-visible order of works (``queue_order``) and one job
per section per stage (``jobs``). The rules (priority, lease expiry) live in core/queue;
this module only stores and fetches."""

from __future__ import annotations

import json
import sqlite3
from typing import Collection

from ....base.ids import stable_id
from ....base.models import Job, QueueEntry
from ....base.vocab import STAGE_POOL, JobState, Pool, Stage, WorkKind
from ....core.ports.queue import Candidate
from ....core.queue.ahead import LATER, SOON, Plan
from ....core.queue.rules import STAGE_RANK, eligible
from . import choices


def _entry(r: sqlite3.Row) -> QueueEntry:
    return QueueEntry(work_id=r["work_id"], position=r["position"], paused=bool(r["paused"]),
                      requested_by=r["requested_by"], updated_at=r["updated_at"])


def job_from_row(r: sqlite3.Row) -> Job:
    return Job(id=r["id"], section_id=r["section_id"], stage=Stage(r["stage"]), pool=Pool(r["pool"]),
               state=JobState(r["state"]), input_hash=r["input_hash"], config_hash=r["config_hash"],
               created_at=r["created_at"], updated_at=r["updated_at"], render_key=r["render_key"],
               priority_hint=r["priority_hint"], attempts=r["attempts"], lease_id=r["lease_id"],
               leased_by=r["leased_by"], lease_expires_at=r["lease_expires_at"], last_error=r["last_error"])


_STAGE_RANK = "CASE j.stage " + " ".join(f"WHEN '{s.value}' THEN {i}" for s, i in STAGE_RANK.items()) + " END"

# A first section nobody wants is never narrated, so the rest of an upload doesn't wait for it.
_FIRST_UNWANTED = f"SELECT s.work_id FROM sections s WHERE s.ordinal = 1 AND {choices.UNWANTED}"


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

    def change_narration(self, work_id: str, old: str, new: str, config_hash: str, now: str) -> int:
        """The work's sections waiting to be narrated by one voice preset get another. One being narrated is
        done again after that."""
        jobs = self.con.execute(
            "SELECT id, section_id, state, input_hash, priority_hint FROM jobs WHERE stage = 'render' AND render_key = ? "
            "AND state IN ('pending', 'leased') AND section_id IN (SELECT id FROM sections WHERE work_id = ?)", (old, work_id)).fetchall()
        for j in jobs:
            if j["state"] == "pending":
                self.set_state(j["id"], JobState.CANCELLED, 0, now)
            self.enqueue(j["section_id"], Stage.RENDER, now, render_key=new, input_hash=j["input_hash"],
                         config_hash=config_hash, priority_hint=j["priority_hint"])
        return len(jobs)

    def narrations_waiting(self, work_id: str) -> dict[str, int]:
        """Per voice preset: the sections waiting for it or being narrated."""
        return dict(self.con.execute(
            "SELECT j.render_key, COUNT(*) FROM sections s CROSS JOIN jobs j ON j.section_id = s.id WHERE s.work_id = ? "
            f"AND s.removed_at IS NULL AND NOT {choices.UNWANTED} AND j.stage = 'render' AND j.state IN ('pending', 'leased') GROUP BY 1", (work_id,)).fetchall())

    def cancel_narration(self, work_id: str, render_key: str, now: str) -> int:
        return self.con.execute(
            "UPDATE jobs SET state = 'cancelled', updated_at = ? WHERE stage = 'render' AND render_key = ? AND state = 'pending' "
            "AND section_id IN (SELECT id FROM sections WHERE work_id = ?)", (now, render_key, work_id)).rowcount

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

    # ---------------- JobStore (the queue service's port) ----------------
    def lease_candidates(self, pool: Pool, limit: int, without: Collection[str] = ()) -> list[Candidate]:
        """Walks the unpaused works from the front, first for what is due soon and then for the rest, and stops once
        there are enough. Reading every pending job took a second with 70,000 of them, and a waiting worker asks
        twice a second (PERF_LOG)."""
        works = self.con.execute("SELECT q.work_id, w.kind FROM queue_order q JOIN works w ON w.id = q.work_id "
                                 "WHERE NOT q.paused AND w.removed_at IS NULL ORDER BY q.position").fetchall()
        asked = {r[0] for r in self.con.execute(
            "SELECT DISTINCT s.work_id FROM jobs j INDEXED BY idx_jobs_asked CROSS JOIN sections s ON s.id = j.section_id "
            "WHERE j.pool = ? AND j.state = 'pending' AND j.priority_hint > 0", (Pool(pool).value,))}
        allowed, keys = ("j.render_key NOT IN (SELECT value FROM json_each(?))", [json.dumps(list(without))]) if without else ("1", [])
        out = [c for w in works if w["work_id"] in asked
               for c in self._pending(w["work_id"], pool, limit, f"j.priority_hint > 0 AND {allowed}", keys, start=self._ASKED)]
        due = self._due({w["work_id"] for w in works}, pool)
        for tier in (SOON, LATER):
            for w in works:
                if sum(map(eligible, out)) >= limit:
                    return out
                condition = due[w["work_id"]][tier] if w["work_id"] in due else ("1", []) if tier == LATER else None
                if condition is None:
                    continue
                # The jobs that wait for an upload's first section stay out: they would use up the limit.
                out += self._pending(w["work_id"], pool, limit, f"j.priority_hint <= 0 AND {allowed} AND {condition[0]}" + (
                    " AND (s.ordinal = 1 OR j.stage != 'translate' OR first_done)" if WorkKind(w["kind"]).is_upload else ""),
                    [*keys, *condition[1]], tier)
        return out

    # ---------------- chapters ahead of each listener (core/queue/ahead.py) ----------------
    def plans(self, work_id: str | None = None) -> list[Plan]:
        return [Plan(user_id=r["user_id"], work_id=r["work_id"], keep=r["keep"], first=r["first"], through=r["through"],
                     paused=bool(r["paused"]), on_shelf=r["removed_at"] is None, heard=r["preset_hash"])
                for r in self.con.execute(
                    "SELECT a.*, e.user_id, e.work_id, e.removed_at, e.preset_hash FROM ready_ahead a JOIN library_entries e "
                    "ON e.id = a.entry_id" + (" WHERE e.work_id = ?" if work_id else "") + " ORDER BY e.added_at, e.id",
                    (work_id,) if work_id else ())]

    def save_plan(self, plan: Plan, now: str) -> None:
        """For somebody with the work on their shelf."""
        self.con.execute(
            "INSERT INTO ready_ahead (entry_id, keep, paused, first, through, updated_at) "
            "SELECT id, ?, ?, ?, ?, ? FROM library_entries WHERE user_id = ? AND work_id = ? "
            "ON CONFLICT(entry_id) DO UPDATE SET keep = excluded.keep, paused = excluded.paused, first = excluded.first, "
            "through = excluded.through, updated_at = excluded.updated_at",
            (plan.keep, int(plan.paused), plan.first, plan.through, now, plan.user_id, plan.work_id))

    def ready_after(self, work_id: str, ordinal: int, narration: str | None, user_id: str | None = None) -> int:
        """Chapters with audio after this one, without those this user removed."""
        rest, args = choices.without(user_id)
        return self.con.execute(
            "SELECT COUNT(DISTINCT s.id) FROM sections s JOIN renders r ON r.section_id = s.id WHERE s.work_id = ? AND s.ordinal > ? "
            f"AND s.removed_at IS NULL AND (? IS NULL OR r.preset_hash = ?){rest}", (work_id, ordinal, narration, narration, *args)).fetchone()[0]

    def due_counts(self, work_id: str) -> tuple[int, int] | None:
        """How many chapters are being made for the listeners' next stretches, and how many in all, or None for a work
        nobody has a plan for."""
        due = self._due({work_id}, Pool.RENDER).get(work_id)
        if due is None:
            return None
        asked = ("j.priority_hint > 0", [])          # leased before all others, wherever the listeners are
        return tuple(self._sections_with_jobs(work_id, [asked, *(c for c in which if c)]) for which in ([due[SOON]], due.values()))

    def _sections_with_jobs(self, work_id: str, conditions: list[tuple[str, list]]) -> int:
        return self.con.execute(
            "SELECT COUNT(DISTINCT s.id) FROM sections s CROSS JOIN jobs j ON j.section_id = s.id WHERE s.work_id = ? AND s.removed_at IS NULL "
            f"AND NOT {choices.UNWANTED} AND j.state IN ('pending', 'leased') AND ({' OR '.join(c for c, _ in conditions)})",
            (work_id, *(a for _, args in conditions for a in args))).fetchone()[0]

    def _due(self, work_ids: set[str], pool: Pool) -> dict[str, dict[int, tuple[str, list] | None]]:
        """``ahead.tier`` as SQL conditions, per tier, for the works somebody has a plan for. None: nothing can be due.
        The ones for LATER hold only for jobs that aren't due SOON."""
        plans: dict[str, list[Plan]] = {}
        for p in self.plans():
            if p.work_id in work_ids:
                plans.setdefault(p.work_id, []).append(p)
        unheard = self._unheard(set(plans)) if plans and Pool(pool) is Pool.RENDER else {}
        out = {}
        for work_id, mine in plans.items():
            active = [p for p in mine if p.active]
            soon = self._any([(f"s.ordinal BETWEEN ? AND ? AND {self._voice(p)}", [p.first, p.through, *self._voice_args(p)]) for p in active])
            later = self._any([(self._voice(p), self._voice_args(p)) for p in active if p.keep is None]
                              + [("j.stage = 'render' AND j.render_key = ?", [key]) for key in unheard.get(work_id, ())])
            if soon and later:
                later = (f"{later[0]} AND NOT {soon[0]}", [*later[1], *soon[1]])
            out[work_id] = {SOON: soon, LATER: later}
        return out

    @staticmethod
    def _any(conditions: list[tuple[str, list]]) -> tuple[str, list] | None:
        return ("(" + " OR ".join(f"({c})" for c, _ in conditions) + ")", [a for _, args in conditions for a in args]) if conditions else None

    @staticmethod
    def _voice(p: Plan) -> str:
        return "1" if p.heard is None else "(j.stage != 'render' OR j.render_key = ?)"

    @staticmethod
    def _voice_args(p: Plan) -> list[str]:
        return [] if p.heard is None else [p.heard]

    def _unheard(self, work_ids: set[str]) -> dict[str, list[str]]:
        """The narrations with waiting jobs that nobody with the work on their shelf hears."""
        out: dict[str, list[str]] = {}
        for r in self.con.execute(
                "SELECT DISTINCT s.work_id, j.render_key FROM jobs j INDEXED BY idx_jobs_lease CROSS JOIN sections s ON s.id = j.section_id "
                "WHERE j.pool = 'render' AND j.state IN ('pending', 'leased') AND NOT EXISTS (SELECT 1 FROM library_entries e "
                "WHERE e.work_id = s.work_id AND e.removed_at IS NULL AND (e.preset_hash IS NULL OR e.preset_hash = j.render_key))"):
            if r["work_id"] in work_ids:
                out.setdefault(r["work_id"], []).append(r["render_key"])
        return out

    # Where to start looking. The few jobs asked for have an index of their own. Without being told, SQLite read all pending
    # jobs again for each section of the work, which took a second.
    _BY_SECTION = "sections s CROSS JOIN jobs j ON j.section_id = s.id"
    _ASKED = "jobs j INDEXED BY idx_jobs_asked CROSS JOIN sections s ON s.id = j.section_id"

    def _pending(self, work_id: str, pool: Pool, limit: int = -1, only: str = "1", args: list = [], tier: int = LATER,
                 start: str = _BY_SECTION) -> list[Candidate]:
        """One work's first pending jobs, in the order of ``rules.sort_key``."""
        return [Candidate(job_id=r["id"], section_id=r["section_id"], work_id=r["work_id"], stage=Stage(r["stage"]),
                          attempts=r["attempts"], created_at=r["created_at"], priority_hint=r["priority_hint"],
                          position=r["position"], paused=bool(r["paused"]), work_kind=WorkKind(r["kind"]),
                          ordinal=r["ordinal"], first_section_done=bool(r["first_done"]), tier=tier)
                for r in self.con.execute(
                    "SELECT j.id, j.section_id, s.work_id, j.stage, j.attempts, j.created_at, j.priority_hint, "
                    "q.position, q.paused, w.kind, s.ordinal, "
                    "EXISTS (SELECT 1 FROM sections f JOIN renders r ON r.section_id = f.id "
                    "        WHERE f.work_id = s.work_id AND f.ordinal = 1) "
                    f"OR EXISTS (SELECT 1 FROM ({_FIRST_UNWANTED}) u WHERE u.work_id = s.work_id) AS first_done "
                    f"FROM {start} JOIN works w ON w.id = s.work_id "
                    "JOIN queue_order q ON q.work_id = w.id WHERE s.work_id = ? AND s.removed_at IS NULL "
                    f"AND NOT {choices.UNWANTED} AND j.pool = ? AND j.state = 'pending' AND {only} ORDER BY s.ordinal, {_STAGE_RANK}, j.created_at, j.id "
                    "LIMIT ?", (work_id, Pool(pool).value, *args, limit))]

    def expired_leases(self, now: str) -> list[Job]:
        return [job_from_row(r) for r in self.con.execute(
            "SELECT * FROM jobs WHERE state = 'leased' AND lease_expires_at <= ?", (now,))]

    def mark_leased(self, job_id: str, lease_id: str, worker_id: str, expires_at: str, now: str) -> None:
        self.con.execute("UPDATE jobs SET state = 'leased', lease_id = ?, leased_by = ?, lease_expires_at = ?, "
                         "updated_at = ? WHERE id = ? AND state = 'pending'", (lease_id, worker_id, expires_at, now, job_id))

    def extend_lease(self, lease_id: str, expires_at: str, now: str) -> None:
        self.con.execute("UPDATE jobs SET lease_expires_at = ?, updated_at = ? WHERE lease_id = ? AND state = 'leased'",
                         (expires_at, now, lease_id))

    def job_by_lease(self, lease_id: str) -> Job | None:
        r = self.con.execute("SELECT * FROM jobs WHERE lease_id = ?", (lease_id,)).fetchone()
        return job_from_row(r) if r else None

    def set_state(self, job_id: str, state: JobState, attempts: int, now: str, *, error: str | None = None) -> None:
        keep_lease = JobState(state) is JobState.LEASED
        self.con.execute(
            "UPDATE jobs SET state = ?, attempts = ?, last_error = COALESCE(?, last_error), updated_at = ?"
            + ("" if keep_lease else ", lease_expires_at = NULL, leased_by = NULL") + " WHERE id = ?",
            (JobState(state).value, attempts, error, now, job_id))
