"""The gate between translation and rendering (server side).

After a translate result is recorded: speech prep runs, then every check in
``core.validation``. Pass: the speech layer is stored, speech_prep and validate are recorded
done, and the caller queues the render. Fail: validate is recorded failed with its findings,
and the translate job goes back to pending (one more attempt), or to failed after
``max_attempts`` (the old API shows that as 'error'). Nothing reaches TTS without passing.
"""

from __future__ import annotations

from dataclasses import dataclass, replace

from ...base.ids import content_hash
from ...base.models import Block, Job, SectionDoc, StageRecord, TextLayer
from ...base.vocab import JobState, Stage, StageState
from ..ports.queue import JobStore
from ..ports.storage import SectionStore
from ..ports.works import WorkRepository
from ..validation import Report, ValidationConfig, validate_speech, validate_translation
from . import speech_prep

VERSION = "validate/1"


@dataclass
class GateOutcome:
    passed: bool
    report: Report
    speech_hash: str | None = None
    doc: SectionDoc | None = None


def gate_translation(works: WorkRepository, store: SectionStore, jobs: JobStore, job: Job, doc: SectionDoc,
                     speech_rules: list[tuple[str, str]], now: str, *, cfg: ValidationConfig = ValidationConfig(),
                     max_attempts: int = 3) -> GateOutcome:
    source = [(b.id, b.text) for b in doc.source.blocks]
    translated = {b.id: b.text for b in (doc.translation.blocks if doc.translation else ())}
    report = validate_translation(source, translated, cfg)
    speech, _ = speech_prep.prepare([(bid, translated.get(bid, "")) for bid, _ in source], speech_rules)
    report.findings += validate_speech([(b, t) for b, t in speech if translated.get(b)]).findings
    tr = works.stage_record(job.section_id, Stage.TRANSLATE)
    in_hash = tr.output_hash if tr and tr.output_hash else job.input_hash
    if not report.ok:
        works.record_stage(StageRecord(
            section_id=job.section_id, stage=Stage.VALIDATE, state=StageState.FAILED, input_hash=in_hash,
            config_hash=content_hash([VERSION, cfg.__dict__]), updated_at=now,
            detail={"findings": report.as_dicts()[:50], "by_check": report.by_check(), "attempt": job.attempts + 1}))
        attempts = job.attempts + 1
        summary = "validate: " + ", ".join(f"{k} x{v}" for k, v in report.by_check().items())
        state = JobState.FAILED if attempts >= max_attempts else JobState.PENDING
        jobs.set_state(job.id, state, attempts, now, error=summary)
        return GateOutcome(False, report)
    layer = TextLayer(lang=doc.translation.lang, alignment="blocks", blocks=tuple(Block(b, t) for b, t in speech))
    new_doc = replace(doc, speech=layer)
    store.write_doc(new_doc)
    speech_hash = content_hash([[b, t] for b, t in speech])
    rules_hash = content_hash(sorted(speech_rules))
    works.record_stage(StageRecord(
        section_id=job.section_id, stage=Stage.SPEECH_PREP, state=StageState.DONE,
        input_hash=content_hash([in_hash, rules_hash]), config_hash=content_hash(speech_prep.VERSION),
        output_hash=speech_hash, output_key=store.doc_key(doc.work_id, doc.section_id), updated_at=now))
    works.record_stage(StageRecord(
        section_id=job.section_id, stage=Stage.VALIDATE, state=StageState.DONE, input_hash=speech_hash,
        config_hash=content_hash([VERSION, cfg.__dict__]), updated_at=now, detail={"blocks": len(speech)}))
    return GateOutcome(True, report, speech_hash, new_doc)
