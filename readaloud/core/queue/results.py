"""Recording what a worker sends back: translation blocks become the section document's
translation layer and a translate stage record, then the section waits for audio; a render
becomes a render row (with alignment when the worker sent timings)."""

from __future__ import annotations

from dataclasses import replace

from ...base.ids import content_hash
from ...base.models import Block, Render, Job, SectionDoc, StageRecord, TextLayer
from ...base.vocab import Alignment, Stage, StageState
from ...contracts.v1 import RenderResult, TranslateResult
from .. import edits
from ..ports.storage import SectionStore
from ..ports.works import WorkRepository
from ..stages.rejoin import JOINED
from ..stages.stop_points import LEFT_OUT


def record_translation(works: WorkRepository, store: SectionStore, job: Job, doc: SectionDoc,
                       result: TranslateResult, now: str, *, target_lang: str, left_out: dict | None = None) -> SectionDoc:
    """``left_out``: what a stop point kept from the model (``source_text.left_out``)."""
    expected = [b.id for b in doc.source.blocks]
    got = {b.id: b.text for b in result.blocks}
    missing = [b for b in expected if b not in got]
    layer = TextLayer(lang=target_lang, alignment="blocks",
                      blocks=tuple(Block(b, got[b]) for b in expected if b in got))
    layer, meta = edits.keep(doc, layer, expected[expected.index(left_out["from"]):] if left_out else ())
    meta = {k: v for k, v in meta.items() if k != LEFT_OUT} | ({LEFT_OUT: left_out} if left_out else {})
    new_doc = replace(doc, translation=layer, speech=None,
                      meta={**meta, "translated_by": result.engine.id, "engine_version": result.engine.version})
    doc_hash = store.write_doc(new_doc)
    works.record_stage(StageRecord(
        section_id=job.section_id, stage=Stage.TRANSLATE, state=StageState.DONE, input_hash=job.input_hash,
        config_hash=job.config_hash, output_hash=content_hash([[b.id, b.text] for b in layer.blocks]),
        output_key=store.doc_key(doc.work_id, doc.section_id), updated_at=now,
        detail={"blocks": len(expected), "missing_blocks": missing, "warnings": result.warnings,
                "calls": result.calls.model_dump(), "doc_hash": doc_hash, "joined": len(meta.get(JOINED, {})),
                **({LEFT_OUT: left_out} if left_out else {})}))
    return new_doc


def record_render(works: WorkRepository, job: Job, result: RenderResult, now: str) -> Render:
    render = Render(section_id=job.section_id, preset_hash=job.render_key, input_hash=job.input_hash,
                    audio_key=result.audio_key, duration_s=result.duration_s, bytes=result.bytes,
                    alignment=Alignment.FULL if result.alignment else Alignment.NONE, created_at=now)
    works.save_render(render)
    return render
