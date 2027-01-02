"""/internal/v1: the versioned worker API (contracts/v1). Not used by any worker yet; the
current worker still talks to the old /internal routes until step 11.

    POST /internal/v1/leases      LeaseRequest  -> LeaseBatch  (long-polls up to wait_s when idle)
    POST /internal/v1/heartbeat   Heartbeat     -> Ack
    POST /internal/v1/results     TranslateResult | RenderResult | TitlesResult | StageFailure -> Ack

A message whose ``contract`` this server doesn't speak gets HTTP 409 with the supported
versions. No auth: tailnet only (CLAUDE.md invariant).
"""

from __future__ import annotations

import asyncio
import json
import logging
from typing import Callable

from fastapi import APIRouter, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse

from ....base.ids import content_hash, legacy_hash
from ....base.models import SectionDoc, VoicePreset
from ....base.vocab import JobState, Pool, Stage
from ....contracts import UnsupportedContract, check_version
from ....contracts.v1 import (Ack, Heartbeat, Lease, LeaseBatch, LeaseRequest, RenderResult, StageFailure,
                              TranslateResult, parse_stage_result)
from ....core.ports.rules import Guess
from ....core.queue import LeaseProblem, QueueService
from ....core.queue.inputs import render_input, speech_lines, translate_input
from ....core.queue.results import record_render, record_translation
from ....core.stages import heading
from ....core.stages.rejoin import rejoined
from ....core.stages.source_text import left_out, to_translate
from ....core.stages.stop_points import StopPoints
from ....core.stages.validate import gate_translation
from ..deps import ServerDeps
from ..narration import queue_render
from ..section_docs import doc_reader, section_doc
from ..voices import beyond
from .compat.common import deps

log = logging.getLogger(__name__)

router = APIRouter()
MOST_GUESSES = 50           # per chapter
LEASES_NOTED = 500


async def _payload(request: Request) -> dict | JSONResponse:
    data = json.loads(await request.body() or b"{}")
    try:
        check_version(data)
    except UnsupportedContract as e:
        return JSONResponse(status_code=409, content={"detail": str(e), "supported": list(e.supported)})
    return data


def _queue(d: ServerDeps, s) -> QueueService:
    return QueueService(s.queue, d.clock, lease_seconds=d.lease_seconds, max_attempts=d.max_attempts)


def _lease_once(d: ServerDeps, req: LeaseRequest) -> list[Lease]:
    if Pool(req.pool) is Pool.RENDER:
        try:                             # somebody waits for it in the app, and it takes seconds
            if (sample := d.samples.lease(d, req.capabilities.voice_features)) is not None:
                return [sample]
        except Exception:
            log.exception("no voice sample handed out")
    out = _lease_jobs(d, req)
    if Pool(req.pool) is Pool.TRANSLATE and req.capabilities.supports_titles:
        try:                             # a chapter's own title first: its narration, which is next, says it
            d.titles.add(*(("section", x.section_id) for x in out), first=True)
            titles = d.titles.lease(d, knows_glossary=req.capabilities.supports_glossary)
        except Exception:                # the chapters are leased already: they still have to reach the worker
            log.exception("no titles handed out")
            titles = None
        if titles is not None:
            out.insert(0, titles)
    return out


def _lease_jobs(d: ServerDeps, req: LeaseRequest) -> list[Lease]:
    """The text comes from the data dir, a network share. It is read when no session is open, because everyone
    else would wait for the share too."""
    with d.store.reading() as s:
        without = beyond(s, d, req.worker_id, req.capabilities.voice_features) if Pool(req.pool) is Pool.RENDER else []
        if not _queue(d, s).anything_to_lease(Pool(req.pool), without):
            return []
    with d.store.session() as s:
        grants = _queue(d, s).lease(Pool(req.pool), req.worker_id, req.limit, without)
    if not grants:
        return []
    out: list[Lease] = []
    unusable: list[tuple[str, str]] = []
    try:
        with d.store.reading() as s:
            prepared = [(g, _prepare_lease(d, s, g, req.capabilities.supports_glossary)) for g in grants if _still_leased(s, g)]
        for g, build in prepared:
            lease = build()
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
                try:
                    _queue(d, s).fail(lease_id, "permanent", why)
                except LeaseProblem:     # cancelled or retried meanwhile: nothing left to fail
                    pass
    return out


def _to_translate(d: ServerDeps, doc: SectionDoc | None) -> SectionDoc | None:
    """The document whose source blocks go to the model and come back from it: the same for a lease and its result."""
    stage = d.translate_config.get("translate_stage", {})
    if doc is None or not stage.get("rejoin_cut_paragraphs", True):
        return doc
    return rejoined(doc, stage.get("cut_style_share", 0.15), _junk(d))


def _junk(d: ServerDeps) -> list[str]:
    return d.translate_config.get("translate_stage", {}).get("source_junk", [])


def _stops(d: ServerDeps, s, work_id: str) -> StopPoints:
    return StopPoints(tuple(p.text for p in s.rules.stop_points(work_id)), d.translate_config.get("translate_stage", {}).get("stop_points_after", 0.5))


def _note_stops(d: ServerDeps, lease_id: str, stops: StopPoints) -> None:
    """Somebody can change the stop points while a chapter is being translated: its result is judged by the ones it was
    leased with. After a restart of the server, by today's."""
    d.stops_leased[lease_id] = stops
    for old in list(d.stops_leased)[:-LEASES_NOTED]:
        d.stops_leased.pop(old, None)


def _still_leased(s, g) -> bool:
    """False if the job was cancelled or retried since it was leased; the worker's result would be refused."""
    job = s.queue.job(g.job_id)
    return job is not None and job.state is JobState.LEASED and job.lease_id == g.lease_id


def _prepare_lease(d: ServerDeps, s, g, knows_glossary: bool) -> Callable[[], Lease | str]:
    """Takes what is needed from the database. The function it returns reads the text and gives what the
    worker gets, or why the job can never be done."""
    section, work = s.works.section(g.candidate.section_id), s.works.get_work(g.candidate.work_id)
    if section is None or work is None:
        return lambda: "the section was removed"
    job = s.queue.job(g.job_id)
    read_doc = doc_reader(s, d, section, work)
    translate = job.stage is Stage.TRANSLATE
    rules = s.rules.rules_for(Stage.TRANSLATE if translate else Stage.SPEECH_PREP, work.id)
    preset = None if translate else s.works.preset(job.render_key)
    stops = _stops(d, s, work.id)

    def build() -> Lease | str:
        doc = read_doc()
        if doc is None:
            return "no source text for this section"
        if translate:
            _note_stops(d, g.lease_id, stops)
            doc = _to_translate(d, doc)
            inp = translate_input(doc, rules, target_lang=work.target_lang, junk=_junk(d), stops=stops,
                                  knows_glossary=knows_glossary)
            config = d.translate_config
        elif preset is None:
            return f"unknown voice preset {job.render_key}"
        else:
            title = heading.to_say(section.title, section.title_translated, section.number, [t for _, t in speech_lines(doc)][:3]) \
                if d.say_titles and heading.wanted(doc) else ""
            inp, config = render_input(doc, rules, preset, job.render_key, title), {"preset": preset.to_dict(), "say_titles": d.say_titles}
        return Lease(lease_id=g.lease_id, job_id=g.job_id, stage=job.stage.value, work_id=work.id, section_id=section.id,
                     expires_at=g.expires_at.replace(" ", "T") + "Z", input=inp, config=config,
                     config_hash=content_hash(config))
    return build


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
    if d.titles.owns(msg.lease_id):
        try:
            d.titles.record(d, msg)
        except Exception as e:           # they are found again; an error would leave the worker thinking it is busy
            log.exception("titles not recorded")
            return Ack(accepted=False, reason=f"{type(e).__name__}: {e}").model_dump(mode="json")
        return Ack(accepted=True).model_dump(mode="json")
    if d.samples.owns(msg.lease_id):
        why_not = d.samples.record(d, msg)
        if why_not:
            log.warning("a voice sample wasn't recorded: %s", why_not)
        return Ack(accepted=why_not is None, reason=why_not).model_dump(mode="json")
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
                doc = _to_translate(d, section_doc(s, d, section, work))
                stops = d.stops_leased.get(msg.lease_id) or _stops(d, s, work.id)
                doc = record_translation(s.works, d.files, job, doc, msg, now, target_lang=work.target_lang,
                                         left_out=left_out(doc, _junk(d), stops))
                s.rules.save_guesses(section.id, [Guess(g.source, g.times, g.context, g.english, original=g.original) for g in msg.guesses[:MOST_GUESSES]], now)
                d.titles.add(("work", work.id), ("section", section.id))
                rules = [(r.find_text, r.replace_text) for r in s.rules.rules_for(Stage.SPEECH_PREP, work.id)]
                source_rules = [(r.find_text, r.replace_text) for r in s.rules.rules_for(Stage.TRANSLATE, work.id)]
                gate = gate_translation(s.works, d.files, s.queue, s.queue.job(job.id), doc, rules, now,
                                        sent=to_translate(doc, source_rules, _junk(d), stops), cfg=d.validation, max_attempts=d.max_attempts)
                if not gate.passed:      # back to translate (or failed): nothing unvalidated is rendered
                    return Ack(accepted=True, reason="validate failed: " + ", ".join(
                        f"{k} x{v}" for k, v in gate.report.by_check().items())).model_dump(mode="json")
                queue_render(s, d, work, section, gate.speech_hash, now, asked=job.priority_hint > 0)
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
