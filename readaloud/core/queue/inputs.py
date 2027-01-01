"""What goes in a lease: the stage input the worker needs, built from the section document
and the replacement rules. Text travels in the lease, so the worker never reads the shared
drive for text (proposal section 4)."""

from __future__ import annotations

from typing import Sequence

from ...base.models import ReplacementRule, SectionDoc, VoicePreset
from ...contracts.v1 import Block, RenderInput, SentenceRef, TranslateInput, VoicePresetV1
from ..stages import speech_prep
from ..stages.source_text import to_translate
from ..stages.stop_points import StopPoints


def _pairs(rules: list[ReplacementRule]) -> list[tuple[str, str]]:
    return [(r.find_text, r.replace_text) for r in rules]


def translate_input(doc: SectionDoc, rules: list[ReplacementRule], *, target_lang: str, junk: Sequence[str] = (),
                    stops: StopPoints = StopPoints()) -> TranslateInput:
    """Source blocks with the translate-stage rules already applied (``pre_rules_applied``)."""
    return TranslateInput(source_lang=doc.source.lang, target_lang=target_lang, pre_rules_applied=True,
                          blocks=[Block(id=b.id, text=b.text) for b in to_translate(doc, _pairs(rules), junk, stops)])


def speech_lines(doc: SectionDoc) -> list[tuple[str, str]]:
    """(block id, text) to speak: the speech layer if there is one, else the translation
    (aligned blocks, or the unaligned text line by line under the section's own id)."""
    layer = doc.speech or doc.translation
    if layer is None:
        return []
    if layer.alignment == "blocks" and layer.blocks:
        return [(b.id, b.text) for b in layer.blocks]
    return [(doc.section_id, line) for line in layer.full_text().splitlines() if line.strip()]


def render_input(doc: SectionDoc, rules: list[ReplacementRule], preset: VoicePreset, render_key: str) -> RenderInput:
    """Sentences for TTS. A section that passed the validate gate has a speech layer (rules
    already applied, tone marks stripped): it is only split into sentences. A migrated section
    without one (rendered by the old path) gets the speech-prep rules applied here."""
    if doc.speech is not None and doc.speech.alignment == "blocks":
        _, sents = speech_prep.prepare([(b.id, b.text) for b in doc.speech.blocks], [])
    else:
        _, sents = speech_prep.prepare(speech_lines(doc), _pairs(rules))
    sentences = [SentenceRef(block_id=s.block_id, index=s.index, text=s.text) for s in sents]
    return RenderInput(sentences=sentences, preset=VoicePresetV1.from_model(preset), render_key=render_key)
