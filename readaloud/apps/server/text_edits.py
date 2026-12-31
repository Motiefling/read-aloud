"""Saving what people correct in a chapter's text, and having the chapter narrated again (DESIGN_LOG D39).

The text is on the network share, so it is read and written outside a database session (D26). One save at a time:
two people's corrections of one chapter must not overwrite each other."""

from __future__ import annotations

import threading

from ...base.ids import legacy_hash
from ...base.vocab import JobState, Stage
from ...core.edits import Change, EditConflict, EditRefused, corrected
from ...core.stages.speech_prep import prepare
from ...core.stages.validate import gate_edited, gate_source
from ...core.validation import validate_speech
from .deps import ServerDeps
from .narration import queue_render, speech_rules
from .section_docs import doc_reader

_one_at_a_time = threading.Lock()


def save_corrections(d: ServerDeps, uid: str, section, work, changes: list[Change]) -> int:
    """How many paragraphs changed. If any did, the chapter is queued for narration in every version somebody hears;
    until that is done the old audio stays. Raises ``EditRefused``."""
    with _one_at_a_time:
        now = d.now()
        with d.store.reading() as s:
            if any(j.stage is Stage.TRANSLATE for j in s.queue.active_jobs(section.id)):
                raise EditConflict("This chapter is being translated again. Correct it when that is done.")
            read_doc, rules = doc_reader(s, d, section, work), speech_rules(s, work.id)
        doc = read_doc()
        if doc is None or doc.reading is None:
            raise EditConflict("This chapter has no text to correct yet.")
        new, changed = corrected(doc, changes, by=uid, at=now)
        if not changed:
            return 0
        speech_hash, records = _prepare(d, new, changed, rules, now)
        with d.store.session() as s:
            for r in records:
                s.works.record_stage(r)
            if speech_hash is None:
                before = s.works.stage_record(section.id, Stage.SPEECH_PREP)
                speech_hash = before.input_hash if before else legacy_hash(None)
            s.queue.finish_active(section.id, JobState.CANCELLED, now)
            queue_render(s, d, work, section, speech_hash, now, asked=True)
            if s.queue.entry(work.id) is None:
                s.queue.add(work.id, now, requested_by=uid)
    d.wake()
    return len(changed)


def _prepare(d: ServerDeps, doc, changed: list[str], rules: list[tuple[str, str]], now: str):
    """Checks and writes the document. (the speech layer's hash, the stages to record)"""
    if doc.translation is None:
        gate, records = gate_source(d.files, doc, rules, now, cfg=d.validation)
    elif doc.translation.alignment == "blocks":
        gate, records = gate_edited(d.files, doc, rules, now, cfg=d.validation)
    else:            # the old app's text has no speech layer: it is prepared when it is narrated, so only this is checked
        lines = doc.translation.full_text().splitlines()
        said, _ = prepare([(b, lines[int(b.split(".")[1]) - 1]) for b in changed], rules)
        if not validate_speech(said).ok:
            raise EditRefused(_UNSPEAKABLE)
        d.files.write_doc(doc)
        return None, []
    if not gate.passed:
        raise EditRefused(_UNSPEAKABLE)
    return gate.speech_hash, records


_UNSPEAKABLE = "The voice can't read Chinese characters. Take them out, or check the word fixes for this book."
