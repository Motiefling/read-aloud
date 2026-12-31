"""The gate between translation and rendering (server side).

After a translate result is recorded: speech prep runs, then every check in
``core.validation``. Pass: the speech layer is stored, speech_prep and validate are recorded
done, and the caller queues the render. Fail: validate is recorded failed with its findings,
and the translate job goes back to pending (one more attempt), or to failed after
``max_attempts`` (the old API shows that as 'error'). Nothing reaches TTS without passing.

Text that is already in the target language goes through ``gate_source`` instead: no translation to check, the
same speech prep, the same last check.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import Callable

from ...base.ids import content_hash
from ...base.models import Block, Job, SectionDoc, StageRecord, TextLayer
from ...base.vocab import JobState, Stage, StageState
from ..ports.queue import JobStore
from ..ports.storage import SectionStore
from ..ports.works import WorkRepository
from ..edits import edited_blocks
from ..rules.replacements import apply_pre_replacements
from ..validation import Report, ValidationConfig, validate_speech, validate_translation
from ..validation import patterns as P
from . import as_written, speech_prep

VERSION = "validate/2"


@dataclass
class GateOutcome:
    passed: bool
    report: Report
    speech_hash: str | None = None
    doc: SectionDoc | None = None


def gate_translation(works: WorkRepository, store: SectionStore, jobs: JobStore, job: Job, doc: SectionDoc,
                     speech_rules: list[tuple[str, str]], now: str, *, source_rules: list[tuple[str, str]] = (),
                     cfg: ValidationConfig = ValidationConfig(), max_attempts: int = 3) -> GateOutcome:
    """``source_rules``: the translate-stage rules. The translation is compared with the text the model was given, so
    an ad that a rule takes out isn't missed in the English."""
    source = [(b.id, apply_pre_replacements(b.text, source_rules)) for b in doc.source.blocks]
    translated = {b.id: b.text for b in (doc.translation.blocks if doc.translation else ())}
    report = validate_translation(source, translated, cfg)
    by_hand = edited_blocks(doc)     # its length and wording are a person's choice; it still has to be speakable
    report.findings = [f for f in report.findings if f.block_id not in by_hand]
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
    speech_hash, new_doc = _record_passed(works.record_stage, store, job.section_id, doc, doc.translation.lang, speech, speech_rules,
                                          in_hash, now, cfg)
    return GateOutcome(True, report, speech_hash, new_doc)


def gate_edited(store: SectionStore, doc: SectionDoc, speech_rules: list[tuple[str, str]], now: str, *,
                cfg: ValidationConfig = ValidationConfig()) -> tuple[GateOutcome, list[StageRecord]]:
    """A translation a person corrected: it was checked against its source when it was made, so what is left is
    whether it can be spoken. Writes the document and returns the records, like ``gate_source``."""
    texts = [(b.id, b.text) for b in doc.translation.blocks]
    speech, _ = speech_prep.prepare(texts, speech_rules)
    report = validate_speech(speech)
    if not report.ok:
        return GateOutcome(False, report), []
    records: list[StageRecord] = []
    speech_hash, new_doc = _record_passed(records.append, store, doc.section_id, doc, doc.translation.lang, speech,
                                          speech_rules, content_hash(texts), now, cfg, edited=len(edited_blocks(doc)))
    return GateOutcome(True, report, speech_hash, new_doc), records


def gate_source(store: SectionStore, doc: SectionDoc, speech_rules: list[tuple[str, str]], now: str, *,
                cfg: ValidationConfig = ValidationConfig()) -> tuple[GateOutcome, list[StageRecord]]:
    """Prepares a section that needs no translation: translate is recorded skipped. Chinese characters in an English
    text are quotations, not a failed translation, so they are left out of the narration (never of the text
    shown) and counted. Writes the document and returns the records, so a whole book can be prepared without holding
    the database."""
    dropped = sum(P.ideograph_count(b.text) for b in doc.source.blocks)
    speech = as_written.speech([(b.id, b.text) for b in doc.source.blocks], speech_rules)
    report = validate_speech(speech)
    in_hash = content_hash([[b.id, b.text] for b in doc.source.blocks])
    records = [StageRecord(
        section_id=doc.section_id, stage=Stage.TRANSLATE, state=StageState.SKIPPED, input_hash=in_hash,
        config_hash=content_hash(VERSION), output_hash=in_hash, updated_at=now,
        detail={"why": f"already in {doc.source.lang}"})]
    if not report.ok:                # only a replacement rule can put something unspeakable in here
        records.append(StageRecord(
            section_id=doc.section_id, stage=Stage.VALIDATE, state=StageState.FAILED, input_hash=in_hash,
            config_hash=content_hash([VERSION, cfg.__dict__]), updated_at=now,
            detail={"findings": report.as_dicts()[:50], "by_check": report.by_check()}))
        return GateOutcome(False, report), records
    speech_hash, new_doc = _record_passed(records.append, store, doc.section_id, doc, doc.source.lang, speech, speech_rules,
                                          in_hash, now, cfg, version=as_written.VERSION, characters_not_spoken=dropped)
    return GateOutcome(True, report, speech_hash, new_doc), records


def _record_passed(record: Callable[[StageRecord], None], store: SectionStore, section_id: str, doc: SectionDoc, lang: str,
                   speech: list[tuple[str, str]], speech_rules: list[tuple[str, str]], in_hash: str, now: str,
                   cfg: ValidationConfig, *, version: str = speech_prep.VERSION, **detail) -> tuple[str, SectionDoc]:
    layer = TextLayer(lang=lang, alignment="blocks", blocks=tuple(Block(b, t) for b, t in speech))
    new_doc = replace(doc, speech=layer)
    store.write_doc(new_doc)
    speech_hash = content_hash([[b, t] for b, t in speech])
    rules_hash = content_hash(sorted(speech_rules))
    record(StageRecord(
        section_id=section_id, stage=Stage.SPEECH_PREP, state=StageState.DONE,
        input_hash=content_hash([in_hash, rules_hash]), config_hash=content_hash(version),
        output_hash=speech_hash, output_key=store.doc_key(doc.work_id, doc.section_id), updated_at=now))
    record(StageRecord(
        section_id=section_id, stage=Stage.VALIDATE, state=StageState.DONE, input_hash=speech_hash,
        config_hash=content_hash([VERSION, cfg.__dict__]), updated_at=now, detail={"blocks": len(speech), **detail}))
    return speech_hash, new_doc
