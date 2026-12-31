"""The chapters of an uploaded book: written to the share first, then recorded and queued in one transaction."""

from __future__ import annotations

from dataclasses import dataclass

from ...adapters.persistence.sqlite.compat_store import CompatWorkState
from ...base.ids import content_hash, new_id
from ...base.models import Section, SectionDoc, StageRecord, TextLayer, Work
from ...base.vocab import Stage, StageState
from ...core.ports.document import DocumentError, DocumentReader, DocumentSection
from ...core.queue.rules import boost_for
from ...core.stages import normalize
from ...core.stages.validate import gate_source
from .deps import ServerDeps
from .narration import queue_render


@dataclass(frozen=True)
class StoredChapter:
    section: Section
    records: list[StageRecord]
    text_hash: str
    speech_hash: str | None = None      # None: waits for its translation


def store_chapter(d: ServerDeps, work: Work, reader: DocumentReader, ordinal: int, number: int,
                   chapter: DocumentSection, rules: list[tuple[str, str]], now: str) -> StoredChapter:
    section = Section(id=new_id(), work_id=work.id, ordinal=ordinal, number=number, title=chapter.title, created_at=now)
    blocks = normalize.blocks_from_text("\n".join(chapter.paragraphs), ordinal)
    doc = SectionDoc(work_id=work.id, section_id=section.id, source=TextLayer(lang=work.source_lang, blocks=blocks),
                     meta={"from": "upload"})
    text_hash = content_hash([[b.id, b.text] for b in blocks])
    records = [StageRecord(section_id=section.id, stage=stage, state=StageState.DONE, input_hash=text_hash,
                           config_hash=content_hash(config), output_hash=text_hash, updated_at=now,
                           output_key=d.files.doc_key(work.id, section.id), detail={"blocks": len(blocks)})
               for stage, config in ((Stage.ACQUIRE, f"upload/{reader.id}/{reader.version}"), (Stage.NORMALIZE, normalize.VERSION))]
    if work.needs_translation:
        d.files.write_doc(doc)
        return StoredChapter(section, records, text_hash)
    outcome, more = gate_source(d.files, doc, rules, now, cfg=d.validation)
    if not outcome.passed:
        raise DocumentError("A word fix for all books puts Chinese or pinyin into this one, which can’t be narrated.")
    return StoredChapter(section, records + more, text_hash, outcome.speech_hash)


def record_chapters(s, d: ServerDeps, work: Work, chapters: list[StoredChapter], now: str) -> None:
    for c in chapters:
        s.works.add_section(c.section)
        for r in c.records:
            s.works.record_stage(r)
        if c.speech_hash is None:
            s.queue.enqueue(c.section.id, Stage.TRANSLATE, now, input_hash=c.text_hash, config_hash=content_hash(normalize.VERSION),
                            priority_hint=boost_for(work.kind, c.section.ordinal))
        else:
            queue_render(s, d, work, c.section, c.speech_hash, now)
    s.compat.save_state(CompatWorkState(work.id, len(chapters)))
