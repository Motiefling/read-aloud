"""Corrections people make to a chapter's text: a wrong word, a page header in the middle of a sentence.

They go into the text that is read (the translation, or the source of a book that needed none), under the same block
ids. What was there before stays in the document's ``meta["edits"]``, so nothing is lost and every paragraph can be put
back. A chapter that is translated again keeps its corrected paragraphs (``keep``).
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import Collection

from ..base.models import Block, SectionDoc, TextLayer

SET_ASIDE = "edits_left_out"      # the same with the corrected "text": in paragraphs a stop point leaves out now
EDITS = "edits"            # block id -> {"was": the text before anybody touched it, "by", "at"}


class EditRefused(ValueError):
    """The reason in words, for the person."""


class EditConflict(EditRefused):
    """The paragraph isn't what the person was looking at."""


@dataclass(frozen=True, slots=True)
class Paragraph:
    block_id: str
    text: str
    original: str | None = None      # what it was, if somebody corrected it


@dataclass(frozen=True, slots=True)
class Change:
    block_id: str
    was: str                         # what the person saw
    text: str


def _plain(text: str) -> str:
    return " ".join(text.split())


def _blocks(layer: TextLayer) -> list[tuple[str, str]]:
    """Text from the old app has no blocks: there a paragraph is a line, and its number is its id."""
    if layer.alignment == "blocks" and layer.blocks:
        return [(b.id, b.text) for b in layer.blocks]
    return [(f"line.{i}", line) for i, line in enumerate(layer.full_text().splitlines(), 1)]


def _with_blocks(layer: TextLayer, blocks: list[tuple[str, str]]) -> TextLayer:
    if layer.alignment == "blocks" and layer.blocks:
        return replace(layer, blocks=tuple(Block(b, t) for b, t in blocks))
    return replace(layer, text="\n".join(t for _, t in blocks))


def paragraphs(doc: SectionDoc) -> list[Paragraph]:
    """What can be corrected. An emptied paragraph is still here, so it can be put back."""
    edits = doc.meta.get(EDITS, {})
    return [Paragraph(b, t, edits[b]["was"] if b in edits else None)
            for b, t in (_blocks(doc.reading) if doc.reading else []) if t.strip() or b in edits]


def corrected(doc: SectionDoc, changes: list[Change], *, by: str, at: str) -> tuple[SectionDoc, list[str]]:
    """The document with the changes, and the ids of the paragraphs that really changed. Its speech layer is still the old
    one: the gates in ``stages.validate`` make the new one."""
    texts = dict(_blocks(doc.reading)) if doc.reading else {}
    edits = dict(doc.meta.get(EDITS, {}))
    changed = []
    for c in changes:
        now = texts.get(c.block_id)
        if now is None or _plain(now) != _plain(c.was):
            raise EditConflict("Somebody else changed this text in the meantime. Open it again to see how it is now.")
        new = _plain(c.text)
        if new == _plain(now):
            continue
        if not new and doc.translation is not None:
            raise EditRefused("A paragraph of a translation can't be left empty.")
        was = edits[c.block_id]["was"] if c.block_id in edits else now
        if new == _plain(was):
            edits.pop(c.block_id, None)
            new = was
        else:
            edits[c.block_id] = {"was": was, "by": by, "at": at}
        texts[c.block_id] = new
        changed.append(c.block_id)
    if not changed:
        return doc, []
    if not any(ch.isalnum() for t in texts.values() for ch in t):
        raise EditRefused("There would be nothing left to read aloud.")
    layer = _with_blocks(doc.reading, list(texts.items()))
    part = "source" if doc.translation is None else "translation"
    return replace(doc, **{part: layer}, meta={**doc.meta, EDITS: edits}), changed


def keep(doc: SectionDoc, layer: TextLayer, left_out: Collection[str] = ()) -> tuple[TextLayer, dict]:
    """(a new translation with the paragraphs people corrected in the one before, the document's meta). Putting one
    back now gives the new translation of it. Corrections of a text without blocks can't be placed; they stay noted.
    Those in ``left_out`` blocks are set aside until the block is translated again."""
    edits, aside = doc.meta.get(EDITS, {}), doc.meta.get(SET_ASIDE, {})
    old, new = dict(_blocks(doc.translation)) if doc.translation else {}, dict(_blocks(layer))
    texts = {b: e["text"] for b, e in aside.items() if b in new} | {b: old[b] for b in edits if b in old and b in new}
    if not texts:
        return layer, doc.meta
    notes = {b: {k: v for k, v in e.items() if k != "text"} for b, e in aside.items()} | edits
    away = {b: e for b, e in aside.items() if b not in texts} | {b: {**notes[b], "text": t} for b, t in texts.items() if b in left_out}
    kept = {b: t for b, t in texts.items() if b not in left_out}
    meta = {k: v for k, v in doc.meta.items() if k != SET_ASIDE} | ({SET_ASIDE: away} if away else {})
    meta[EDITS] = {b: e for b, e in edits.items() if b not in away} | {b: {**notes[b], "was": new[b]} for b in kept}
    return _with_blocks(layer, list({**new, **kept}.items())), meta


def edited_blocks(doc: SectionDoc) -> set[str]:
    return set(doc.meta.get(EDITS, {}))
