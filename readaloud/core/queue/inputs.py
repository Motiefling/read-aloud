"""What goes in a lease: the stage input the worker needs, built from the section document
and the replacement rules. Text travels in the lease, so the worker never reads the shared
drive for text (proposal section 4)."""

from __future__ import annotations

from ...base.models import ReplacementRule, SectionDoc, VoicePreset
from ...contracts.v1 import Block, RenderInput, SentenceRef, TranslateInput, VoicePresetV1
from ..rules.replacements import apply_post_replacements, apply_pre_replacements


def _pairs(rules: list[ReplacementRule]) -> list[tuple[str, str]]:
    return [(r.find_text, r.replace_text) for r in rules]


def translate_input(doc: SectionDoc, rules: list[ReplacementRule], *, target_lang: str) -> TranslateInput:
    """Source blocks with the translate-stage rules already applied (``pre_rules_applied``)."""
    pairs = _pairs(rules)
    return TranslateInput(source_lang=doc.source.lang, target_lang=target_lang, pre_rules_applied=True,
                          blocks=[Block(id=b.id, text=apply_pre_replacements(b.text, pairs)) for b in doc.source.blocks])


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
    """Sentences (one per line for now; the speech_prep stage, step 13, splits properly)
    with the speech_prep-stage rules applied."""
    pairs = _pairs(rules)
    sentences = [SentenceRef(block_id=bid, index=i, text=apply_post_replacements(text, pairs))
                 for i, (bid, text) in enumerate(speech_lines(doc))]
    return RenderInput(sentences=sentences, preset=VoicePresetV1.from_model(preset), render_key=render_key)
