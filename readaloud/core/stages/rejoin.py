"""Paragraphs the site cut in two in the middle of a sentence, put back together before translating.

Given "[7] ...he would of course not be poli" and "[8] te.", the model translates the whole sentence under 7 and the
*next* paragraph under 8, and from there text lands under the wrong number or twice (DESIGN_LOG D43). So the pieces
become one block, under the first piece's id. The other ids are gone from the chapter, in every layer alike; the pieces as
they were fetched stay in the document's ``meta["joined"]``.

A cut is only assumed where the text shows one:
- the next paragraph starts with something no paragraph starts with (a comma, a full stop, a closing quote), or
- the paragraph ends with a comma, or with a bare character although it is prose (it has punctuation further in, or is
  itself the rest of a cut), and the next one goes on with a character.
Headings, lists and "he said" before a quote end without punctuation too, and stay as they are. So does a chapter in which
bare endings are common: there it is how the author writes.
"""

from __future__ import annotations

import re
from dataclasses import replace
from typing import Sequence

from ...base.models import Block, SectionDoc
from ..edits import edited_blocks
from ..validation.patterns import IDEOGRAPH
from .source_text import without_junk

JOINED = "joined"                   # first block id -> the texts of the pieces

_CONTINUES = re.compile(r"^[，、。；：！？”’」』）》】]")
_OPEN_END = re.compile(r"[，、]$")
_INNER = re.compile(r"[，。！？；…]")
_HEADING = re.compile(r"^\W*第\s*[0-9０-９〇零一二三四五六七八九十百千两兩]+\s*[章节節回卷集]")
MIN_BLOCKS_FOR_STYLE = 8            # fewer paragraphs than this say nothing about the author's style


def _starts_bare(text: str) -> bool:
    return bool(IDEOGRAPH.match(text))


def _ends_bare(text: str) -> bool:
    return bool(IDEOGRAPH.match(text[-1]))


def cuts(texts: list[str], style_share: float = 0.25) -> list[bool]:
    """For each paragraph, whether it is the rest of the one before it. ``style_share``: with more bare endings than
    this share, they are the author's style."""
    texts = [t.strip() for t in texts]
    out = [False] * len(texts)
    bare = sum(bool(t) and _ends_bare(t) and bool(_INNER.search(t)) for t in texts)
    by_style = len(texts) >= MIN_BLOCKS_FOR_STYLE and bare > style_share * len(texts)
    for i in range(1, len(texts)):
        a, b = texts[i - 1], texts[i]
        if not a or not b or not IDEOGRAPH.search(a) or not IDEOGRAPH.search(b) or _HEADING.match(a) or _HEADING.match(b):
            continue
        if _CONTINUES.match(b):
            out[i] = True
        elif _starts_bare(b):
            prose = bool(_INNER.search(a)) or out[i - 1]
            out[i] = bool(_OPEN_END.search(a)) or (_ends_bare(a) and prose and not by_style)
    return out


def rejoined(doc: SectionDoc, style_share: float = 0.25, junk: Sequence[str] = ()) -> SectionDoc:
    """The document with its cut source paragraphs joined; the same document if there are none. A paragraph somebody
    corrected by hand is left alone, because the correction belongs to that paragraph's id. ``junk``: the site's own
    text (``source_text``), which is no part of a sentence."""
    blocks = doc.source.blocks
    fixed = edited_blocks(doc)
    groups: list[list[Block]] = []
    for b, is_rest in zip(blocks, cuts([without_junk(b.text, junk) for b in blocks], style_share)):
        if is_rest and groups and b.id not in fixed and groups[-1][-1].id not in fixed and groups[-1][0].id not in fixed:
            groups[-1].append(b)
        else:
            groups.append([b])
    joined = {g[0].id: [b.text for b in g] for g in groups if len(g) > 1}
    if not joined:
        return doc
    source = tuple(g[0] if len(g) == 1 else Block(g[0].id, "".join(without_junk(b.text, junk).strip() for b in g))
                   for g in groups)
    return replace(doc, source=replace(doc.source, blocks=source),
                   meta={**doc.meta, JOINED: {**doc.meta.get(JOINED, {}), **joined}})
