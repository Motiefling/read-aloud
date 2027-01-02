"""Two backends for the queue scenario tests: an in-memory JobStore and the SQLite one."""

from __future__ import annotations

from dataclasses import replace

from readaloud.adapters.persistence.sqlite.connection import connect
from readaloud.adapters.persistence.sqlite.migrator import migrate
from readaloud.adapters.persistence.sqlite.queue_repo import SqliteQueueRepository
from readaloud.adapters.persistence.sqlite.works_repo import SqliteWorkRepository
from readaloud.base.ids import stable_id
from readaloud.base.models import Job, Render, Section, VoicePreset, Work
from readaloud.base.vocab import STAGE_POOL, Alignment, JobState, Pool, Stage, WorkKind
from readaloud.core.ports.queue import Candidate
from readaloud.core.queue.rules import boost_for

T0 = "2026-01-01 00:00:00"


class MemoryWorld:
    """JobStore in memory, plus the bits of the world the candidates need."""

    def __init__(self) -> None:
        self.jobs: dict[str, Job] = {}
        self.works: dict[str, WorkKind] = {}
        self.sections: dict[str, tuple[str, int]] = {}
        self.queue: dict[str, list] = {}
        self.renders: set[str] = set()

    # world building
    def add_work(self, work_id, kind=WorkKind.WEB_SERIAL, position=None, paused=False):
        self.works[work_id] = kind
        if position is not None:
            self.queue[work_id] = [position, paused]

    def add_section(self, work_id, ordinal):
        sid = f"{work_id}-s{ordinal}"
        self.sections[sid] = (work_id, ordinal)
        return sid

    def add_job(self, section_id, stage=Stage.TRANSLATE):
        work, ordinal = self.sections[section_id]
        jid = stable_id("job", section_id, stage.value, "")
        self.jobs[jid] = Job(id=jid, section_id=section_id, stage=stage, pool=STAGE_POOL[stage], state=JobState.PENDING,
                             input_hash="h", config_hash="c", created_at=T0, updated_at=T0,
                             priority_hint=boost_for(self.works[work], ordinal))
        return jid

    def add_render(self, section_id):
        self.renders.add(section_id)

    def reorder(self, order):
        for i, w in enumerate(order, 1):
            self.queue[w][0] = i

    def pause(self, work_id, paused=True):
        self.queue[work_id][1] = paused

    def state(self, job_id):
        return self.jobs[job_id]

    # JobStore
    def lease_candidates(self, pool, limit, without=()):
        out = []
        for j in self.jobs.values():
            work, ordinal = self.sections[j.section_id]
            if j.pool is not Pool(pool) or j.state is not JobState.PENDING or work not in self.queue:
                continue
            first = any(s in self.renders for s, (w, o) in self.sections.items() if w == work and o == 1)
            out.append(Candidate(j.id, j.section_id, work, j.stage, j.attempts, j.created_at, self.queue[work][0],
                                 self.queue[work][1], self.works[work], ordinal, first, j.priority_hint))
        return out

    def expired_leases(self, now):
        return [j for j in self.jobs.values() if j.state is JobState.LEASED and j.lease_expires_at <= now]

    def mark_leased(self, job_id, lease_id, worker_id, expires_at, now):
        self.jobs[job_id] = replace(self.jobs[job_id], state=JobState.LEASED, lease_id=lease_id, leased_by=worker_id,
                                    lease_expires_at=expires_at, updated_at=now)

    def extend_lease(self, lease_id, expires_at, now):
        for j in self.jobs.values():
            if j.lease_id == lease_id and j.state is JobState.LEASED:
                self.jobs[j.id] = replace(j, lease_expires_at=expires_at, updated_at=now)

    def job_by_lease(self, lease_id):
        return next((j for j in self.jobs.values() if j.lease_id == lease_id), None)

    def set_state(self, job_id, state, attempts, now, *, error=None):
        j = self.jobs[job_id]
        self.jobs[job_id] = replace(j, state=state, attempts=attempts, updated_at=now, last_error=error or j.last_error,
                                    lease_expires_at=j.lease_expires_at if state is JobState.LEASED else None)


class SqliteWorld:
    """The same world built in a migrated SQLite database; the store is the real adapter."""

    def __init__(self, path) -> None:
        migrate(path, now=T0)
        self.con = connect(path)          # autocommit
        self.works = SqliteWorkRepository(self.con)
        self.store = SqliteQueueRepository(self.con)
        self.preset = VoicePreset.single("af_bella", "kokoro")
        self.works.ensure_preset(self.preset, T0)
        self.kinds = {}

    def add_work(self, work_id, kind=WorkKind.WEB_SERIAL, position=None, paused=False):
        self.kinds[work_id] = kind
        self.works.save_work(Work(id=work_id, title=work_id, source_lang="zh", kind=kind, created_at=T0, updated_at=T0))
        if position is not None:
            self.store.add(work_id, T0, position=position, paused=paused)

    def add_section(self, work_id, ordinal):
        sid = f"{work_id}-s{ordinal}"
        self.works.add_section(Section(id=sid, work_id=work_id, ordinal=ordinal, number=ordinal, created_at=T0))
        return sid

    def add_job(self, section_id, stage=Stage.TRANSLATE):
        work, ordinal = section_id.rsplit("-s", 1)
        return self.store.enqueue(section_id, stage, T0, input_hash="h", config_hash="c",
                                  priority_hint=boost_for(self.kinds[work], int(ordinal)))

    def add_render(self, section_id):
        self.works.save_render(Render(section_id=section_id, preset_hash=self.preset.hash, input_hash="h",
                                      alignment=Alignment.FULL, created_at=T0, audio_key="a.mp3"))

    def reorder(self, order):
        self.store.set_positions(order, T0)

    def pause(self, work_id, paused=True):
        self.store.set_paused(work_id, paused, T0)

    def state(self, job_id):
        return self.store.job(job_id)
