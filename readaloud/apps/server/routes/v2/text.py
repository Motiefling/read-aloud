"""/api/v2 a section's text: to read along, and to correct."""

from __future__ import annotations

import json
from dataclasses import asdict

from fastapi import APIRouter, HTTPException, Request

from .....base.vocab import Stage
from .....core.edits import Change, EditConflict, EditRefused, paragraphs
from .....core.read_along import is_of_this_text, read_along
from .....core.stages.stop_points import LEFT_OUT
from ...narration import speech_rules
from ...section_docs import doc_reader
from ...text_edits import save_corrections
from .schemas import CorrectedOut, CorrectionsIn, ParagraphsOut, SectionText
from .works import deps, section_or_404, user

router = APIRouter()


@router.get("/sections/{section_id}/text", response_model=SectionText,
            summary="The text to read (translated if it needed it) in sentences, with their times when the narration has them (read-along)")
def get_text(section_id: str, http: Request):
    d = deps(http)
    with d.store.reading() as s:
        sec = section_or_404(s, section_id, user(http))
        read_doc = doc_reader(s, d, sec, s.works.get_work(sec.work_id))
        rules = speech_rules(s, sec.work_id)
        render = s.works.latest_render(section_id, s.library.narration(user(http), sec.work_id))
        prepared = s.works.stage_record(section_id, Stage.SPEECH_PREP)
        waiting = any(j.stage is Stage.RENDER for j in s.queue.active_jobs(section_id))
    doc = read_doc()
    if doc is None or doc.reading is None:
        raise HTTPException(404, "no text to read for this section yet")
    times = None
    current = doc.speech is None or (render is not None and is_of_this_text(render, prepared))
    if render is not None and render.audio_key and render.alignment.value == "full" and current:
        raw = d.files.read_text(render.audio_key.rsplit(".", 1)[0] + ".align.json")
        times = json.loads(raw) if raw else None
    shown, timed = read_along(doc, rules, times)
    return {"section_id": section_id, "lang": doc.reading.lang, "timed": timed,
            "narrated_at": render.created_at if render else None, "narrating": waiting,
            "paragraphs": [asdict(p) for p in shown], "left_out": _left_out(doc)}


def _left_out(doc) -> dict | None:
    there = doc.meta.get(LEFT_OUT) if doc.translation is not None else None
    ids = [b.id for b in doc.source.blocks] if there and doc.source else []
    if not there or there["from"] not in ids:
        return None
    return {"stop": there["stop"], "lang": doc.source.lang, "paragraphs": [b.text for b in doc.source.blocks[ids.index(there["from"]):] if b.text.strip()]}


@router.get("/sections/{section_id}/paragraphs", response_model=ParagraphsOut, summary="The text by paragraph, to correct it")
def get_paragraphs(section_id: str, http: Request):
    d = deps(http)
    with d.store.reading() as s:
        sec = section_or_404(s, section_id, user(http))
        read_doc = doc_reader(s, d, sec, s.works.get_work(sec.work_id))
    doc = read_doc()
    if doc is None or doc.reading is None:
        raise HTTPException(404, "no text to read for this section yet")
    return {"section_id": section_id, "lang": doc.reading.lang, "may_be_empty": doc.translation is None,
            "paragraphs": [asdict(p) for p in paragraphs(doc)]}


@router.put("/sections/{section_id}/paragraphs", response_model=CorrectedOut, summary="Correct paragraphs and narrate the section again",
            description="Only the paragraphs in the body change, for everybody who can see the work. The originals are kept: send one "
                        "back as `text` to restore it. An empty text leaves the paragraph out (not in a translation). The old audio "
                        "stays until the new one is ready. 409: the text isn't what the caller saw. 422: it can't be saved like this, "
                        "with the reason in words.")
def put_paragraphs(section_id: str, body: CorrectionsIn, http: Request):
    d, uid = deps(http), user(http)
    with d.store.reading() as s:
        sec = section_or_404(s, section_id, uid)
        work = s.works.get_work(sec.work_id)
    try:
        changed = save_corrections(d, uid, sec, work, [Change(c.block_id, c.was, c.text) for c in body.changes])
    except EditRefused as e:
        raise HTTPException(409 if isinstance(e, EditConflict) else 422, str(e)) from None
    return {"changed": changed}
