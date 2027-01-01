"""Keeping a fetched chapter: its text in the data dir, and the records that say where it came from."""

from __future__ import annotations

from ...adapters.persistence.sqlite.compat_store import CompatWorkState
from ...base.ids import content_hash, new_id
from ...base.models import Section, SectionDoc, StageRecord, TextLayer, Work
from ...base.vocab import Stage, StageState
from ...core.ports.source import ChapterPage
from ...core.stages import normalize
from .deps import ServerDeps

ACQUIRE_VERSION = "acquire/1"


def store_page(s, d: ServerDeps, work: Work, sec: Section, page: ChapterPage, now: str, *, priority_hint: int = 0) -> None:
    """The section exists already. Translating it is queued if the work is in the queue."""
    blocks = normalize.blocks_from_text(page.text, sec.ordinal)
    d.files.write_doc(SectionDoc(work_id=work.id, section_id=sec.id, source=TextLayer(lang=work.source_lang, blocks=blocks),
                                 meta={"from": "acquire", "url": page.url}))
    key = d.files.doc_key(work.id, sec.id)
    raw_hash, blocks_hash = content_hash(page.text), content_hash([[b.id, b.text] for b in blocks])
    s.works.record_stage(StageRecord(section_id=sec.id, stage=Stage.ACQUIRE, state=StageState.DONE,
                                     input_hash=content_hash(page.url), config_hash=content_hash(ACQUIRE_VERSION),
                                     output_hash=raw_hash, output_key=key, updated_at=now,
                                     detail={"url": page.url, "next_url": page.next_url, "chars": len(page.text)}))
    s.works.record_stage(StageRecord(section_id=sec.id, stage=Stage.NORMALIZE, state=StageState.DONE,
                                     input_hash=raw_hash, config_hash=content_hash(normalize.VERSION),
                                     output_hash=blocks_hash, output_key=key, updated_at=now, detail={"blocks": len(blocks)}))
    if s.queue.entry(work.id) is not None:
        s.queue.enqueue(sec.id, Stage.TRANSLATE, now, input_hash=blocks_hash, config_hash=content_hash(ACQUIRE_VERSION),
                        priority_hint=priority_hint)


def add_chapter(s, work: Work, title: str, url: str, now: str) -> Section:
    """One more chapter at the end of the work, without its text."""
    last = s.works.last_section(work.id)
    sec = Section(id=new_id(), work_id=work.id, ordinal=s.works.next_ordinal(work.id), created_at=now,
                  number=(last.number or 0) + 1 if last else 1, title=title or None, source_ref=url)
    s.works.add_section(sec)
    st = s.compat.state(work.id)
    s.compat.save_state(CompatWorkState(work.id, st.total_chapters + 1, st.processed_chapters, st.queue_activity))
    return sec
