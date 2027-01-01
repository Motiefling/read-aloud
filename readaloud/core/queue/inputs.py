"""What goes in a lease: the stage input the worker needs, built from the section document
and the replacement rules. Text travels in the lease, so the worker never reads the shared
drive for text (proposal section 4)."""

from __future__ import annotations

from typing import Iterable, Sequence

from ...base.models import ReplacementRule, SectionDoc, VoicePreset
from ...contracts.v1 import Block, PinnedTerm, RenderInput, SentenceRef, TranslateInput, VoicePresetV1
from ..glossary import split_rules
from ..rules.replacements import Rule
from ..stages import heading, speech_prep
from ..stages.source_text import to_translate
from ..stages.stop_points import StopPoints
from ..validation import validate_speech


def _pairs(rules: list[ReplacementRule]) -> list[tuple[str, str]]:
    return [(r.find_text, r.replace_text) for r in rules]


def pinned_terms(rules: Iterable[Rule]) -> list[PinnedTerm]:
    return [PinnedTerm(source=chinese, target=english) for chinese, english in split_rules(rules)[0]]


def translate_input(doc: SectionDoc, rules: list[ReplacementRule], *, target_lang: str, junk: Sequence[str] = (),
                    stops: StopPoints = StopPoints(), knows_glossary: bool = True) -> TranslateInput:
    """Source blocks with the translate-stage rules already applied (``pre_rules_applied``), and the
    pinned terms beside them. A worker that doesn't know those gets them as it used to: put into the text."""
    pairs = _pairs(rules)
    blocks = to_translate(doc, pairs, junk, stops, terms_in_text=not knows_glossary)
    terms = pinned_terms(pairs) if knows_glossary else []
    return TranslateInput(source_lang=doc.source.lang, target_lang=target_lang, pre_rules_applied=True,
                          blocks=[Block(id=b.id, text=b.text) for b in blocks], glossary=terms)


def speech_lines(doc: SectionDoc) -> list[tuple[str, str]]:
    """(block id, text) to speak: the speech layer if there is one, else the translation
    (aligned blocks, or the unaligned text line by line under the section's own id)."""
    layer = doc.speech or doc.translation
    if layer is None:
        return []
    if layer.alignment == "blocks" and layer.blocks:
        return [(b.id, b.text) for b in layer.blocks]
    return [(doc.section_id, line) for line in layer.full_text().splitlines() if line.strip()]


def _title(text: str, rules: list[ReplacementRule]) -> list[speech_prep.Sentence]:
    """The title is prepared here, not with the text: it can change, and its translation may come later. A word fix
    that makes it unfit to be spoken costs the title, not the chapter. It is one sentence, whatever is in it: cut after
    "vs.", Kokoro reads "viz" instead of "versus"."""
    speech, sents = speech_prep.prepare([(heading.BLOCK, " ".join(text.split()) + "\n")], _pairs(rules))
    return sents if validate_speech(speech).ok else []


def render_input(doc: SectionDoc, rules: list[ReplacementRule], preset: VoicePreset, render_key: str, title: str = "") -> RenderInput:
    """Sentences for TTS. A section that passed the validate gate has a speech layer (rules
    already applied, tone marks stripped): it is only split into sentences. A migrated section
    without one (rendered by the old path) gets the speech-prep rules applied here. ``title`` is said first."""
    if doc.speech is not None and doc.speech.alignment == "blocks":
        _, sents = speech_prep.prepare([(b.id, b.text) for b in doc.speech.blocks], [])
    else:
        _, sents = speech_prep.prepare(speech_lines(doc), _pairs(rules))
    if title and sents:
        sents = [*_title(title, rules), *sents]
    sentences = [SentenceRef(block_id=s.block_id, index=i, text=s.text) for i, s in enumerate(sents)]
    return RenderInput(sentences=sentences, preset=VoicePresetV1.from_model(preset), render_key=render_key)
