"""/internal/v1: the versioned worker API (contracts/v1). Not used by any worker yet; the
current worker still talks to the old /internal routes until step 11.

    POST /internal/v1/leases      LeaseRequest  -> LeaseBatch  (long-polls up to wait_s when idle)
    POST /internal/v1/heartbeat   Heartbeat     -> Ack
    POST /internal/v1/results     TranslateResult | RenderResult | StageFailure -> Ack

A message whose ``contract`` this server doesn't speak gets HTTP 409 with the supported
versions. No auth: tailnet only (CLAUDE.md invariant).
"""

from __future__ import annotations

import asyncio
import json
import logging

from fastapi import APIRouter, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse

from ....base.ids import content_hash, legacy_hash
from ....base.models import VoicePreset
from ....base.vocab import JobState, Pool, Stage
from ....contracts import UnsupportedContract, check_version
from ....contracts.v1 import (Ack, Heartbeat, Lease, LeaseBatch, LeaseRequest, RenderResult, StageFailure,
                              TranslateResult, parse_stage_result)
from ....core.queue import LeaseProblem, QueueService
from ....core.queue.inputs import render_input, translate_input
from ....core.queue.results import record_render, record_translation
from ....core.stages.validate import gate_translation
from ..deps import ServerDeps
from ..section_docs import section_doc
from .compat.common import deps

log = logging.getLogger(__name__)

router = APIRouter()


async def _payload(request: Request) -> dict | JSONResponse:
    data = json.loads(await request.body() or b"{}")
    try:
        check_version(data)
    except UnsupportedContract as e:
        return JSONResponse(status_code=409, content={"detail": str(e), "supported": list(e.supported)})
    return data


def _queue(d: ServerDeps, s) -> QueueService:
    return QueueService(s.queue, d.clock, lease_seconds=d.lease_seconds, max_attempts=d.max_attempts)


def _preset(s, render_key: str) -> VoicePreset | None:
    row = s.con.execute("SELECT body FROM voice_presets WHERE hash = ?", (render_key,)).fetchone()
    return VoicePreset.from_dict(json.loads(row[0])) if row else None


def _lease_once(d: ServerDeps, req: LeaseRequest) -> list[Lease]:
    """The database is locked only while the jobs are marked. The text comes from the data dir, a network
    share, and everyone else would wait for that too."""
    with d.store.reading() as s:
        if not _queue(d, s).anything_to_lease(Pool(req.pool)):
            return []
    with d.store.session() as s:
        grants = _queue(d, s).lease(Pool(req.pool), req.worker_id, req.limit)
    if not grants:
        return []
    out: list[Lease] = []
    unusable: list[tuple[str, str]] = []
    try:
        with d.store.reading() as s:
            for g in grants:
                lease = _lease_with_text(d, s, g)
                if isinstance(lease, Lease):
                    out.append(lease)
                else:
                    unusable.append((g.lease_id, lease))
    except BaseException:                # e.g. the share is down: as if they had never been leased
        with d.store.session() as s:
            _queue(d, s).give_back([g.lease_id for g in grants])
        raise
    if unusable:
        with d.store.session() as s:
            for lease_id, why in unusable:
                _queue(d, s).fail(lease_id, "permanent", why)
    return out


def _lease_with_text(d: ServerDeps, s, g) -> Lease | str:
    """What the worker gets, or why the job can never be done."""
    section, work = s.works.section(g.candidate.section_id), s.works.get_work(g.candidate.work_id)
    job = s.queue.job(g.job_id)
    if section is None or work is None:
        return "the section was removed"
    doc = section_doc(s, d, section, work)
    if doc is None:
        return "no source text for this section"
    if job.stage is Stage.TRANSLATE:
        inp = translate_input(doc, s.rules.rules_for(Stage.TRANSLATE, work.id), target_lang=work.target_lang)
        config = d.translate_config
    else:
        preset = _preset(s, job.render_key)
        if preset is None:
            return f"unknown voice preset {job.render_key}"
        inp = render_input(doc, s.rules.rules_for(Stage.SPEECH_PREP, work.id), preset, job.render_key)
        config = {"preset": preset.to_dict()}
    return Lease(lease_id=g.lease_id, job_id=g.job_id, stage=job.stage.value, work_id=work.id, section_id=section.id,
                 expires_at=g.expires_at.replace(" ", "T") + "Z", input=inp, config=config,
                 config_hash=content_hash(config))


@router.post("/leases")
async def lease(request: Request):
    data = await _payload(request)
    if isinstance(data, JSONResponse):
        return data
    d = deps(request)
    req = LeaseRequest.model_validate(data)
    wait = min(req.wait_s, d.long_poll_max_seconds)
    loop = asyncio.get_running_loop()
    leases = await loop.run_in_executor(None, _lease_once, d, req)
    waited = 0.0
    while not leases and waited < wait:
        await asyncio.sleep(0.5)
        waited += 0.5
        leases = await loop.run_in_executor(None, _lease_once, d, req)
    return LeaseBatch(leases=leases, next_poll_s=0 if leases else 5).model_dump(mode="json")


def _extend(d: ServerDeps, lease_ids: list[str]) -> list[str]:
    with d.store.session() as s:
        return _queue(d, s).heartbeat(lease_ids)


@router.post("/heartbeat")
async def heartbeat(request: Request):
    data = await _payload(request)
    if isinstance(data, JSONResponse):
        return data
    hb = Heartbeat.model_validate(data)
    ok = await run_in_threadpool(_extend, deps(request), hb.lease_ids)
    missing = sorted(set(hb.lease_ids) - set(ok))
    return Ack(accepted=not missing, reason=f"not extended: {', '.join(missing)}" if missing else None).model_dump(mode="json")


class ShareUnavailable(Exception):
    """A render's files aren't (fully) on the data dir as the server sees it."""


def _render_files_missing(d: ServerDeps, msg: RenderResult) -> str | None:
    """Only record audio the server can see: the MP3 with the reported size, and its timing file."""
    mp3 = d.files.local_path(msg.audio_key)
    if mp3 is None or not mp3.is_file():
        return f"{msg.audio_key} not found"
    if mp3.stat().st_size != msg.bytes:
        return f"{msg.audio_key} is {mp3.stat().st_size} bytes, the worker reported {msg.bytes}"
    if msg.alignment:
        align = d.files.local_path(msg.audio_key.rsplit(".", 1)[0] + ".align.json")
        if align is None or not align.is_file():
            return "its .align.json not found"
    return None


@router.post("/results")
async def results(request: Request):
    data = await _payload(request)
    if isinstance(data, JSONResponse):
        return data
    return await run_in_threadpool(_record, deps(request), parse_stage_result(data))


def _record(d: ServerDeps, msg) -> dict | JSONResponse:
    """In a thread: waiting for the database or the share here would stop every other request."""
    now = d.now()
    try:
        with d.store.session() as s:
            q = _queue(d, s)
            if isinstance(msg, StageFailure):
                _, state = q.fail(msg.lease_id, msg.kind, msg.message)
                return Ack(accepted=True, reason=f"job {state.value}").model_dump(mode="json")
            job = q.complete(msg.lease_id)
            section = s.works.section(job.section_id)
            work = s.works.get_work(section.work_id)
            if isinstance(msg, TranslateResult) and job.stage is Stage.TRANSLATE:
                doc = section_doc(s, d, section, work)
                doc = record_translation(s.works, d.files, job, doc, msg, now, target_lang=work.target_lang)
                rules = [(r.find_text, r.replace_text) for r in s.rules.rules_for(Stage.SPEECH_PREP, work.id)]
                gate = gate_translation(s.works, d.files, s.queue, s.queue.job(job.id), doc, rules, now,
                                        cfg=d.validation, max_attempts=d.max_attempts)
                if not gate.passed:      # back to translate (or failed): nothing unvalidated is rendered
                    return Ack(accepted=True, reason="validate failed: " + ", ".join(
                        f"{k} x{v}" for k, v in gate.report.by_check().items())).model_dump(mode="json")
                preset = d.render_preset()
                s.works.ensure_preset(preset, now)
                s.queue.enqueue(section.id, Stage.RENDER, now, render_key=preset.hash, input_hash=gate.speech_hash,
                                config_hash=content_hash(preset.to_dict()))
            elif isinstance(msg, RenderResult) and job.stage is Stage.RENDER:
                missing = _render_files_missing(d, msg)
                if missing:      # share down or not synced yet: record nothing, the lease stays (retried)
                    raise ShareUnavailable(missing)
                record_render(s.works, job, msg, now)
            else:
                raise LeaseProblem(f"a {type(msg).__name__} doesn't answer a {job.stage.value} lease")
    except LeaseProblem as e:
        return Ack(accepted=False, reason=e.reason).model_dump(mode="json")
    except (ShareUnavailable, OSError) as e:    # the data dir (a network share) failed: nothing was recorded
        log.warning("result for lease %s not recorded, data dir problem: %s", msg.lease_id, e)
        return JSONResponse(status_code=503, content={"detail": f"data dir unavailable: {e}"})
    return Ack(accepted=True).model_dump(mode="json")
