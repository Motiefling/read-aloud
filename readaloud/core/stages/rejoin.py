"""Paragraphs the site cut in two in the middle of a sentence, put back together before translating.

Given "[7] ...he would of course not be poli" and "[8] te.", the model translates the whole sentence under 7 and the
*next* paragraph under 8, and from there text lands under the wrong number or twice (DESIGN_LOG D43). So the pieces
become one block, under the first piece's id. The other ids are gone from the chapter, in every layer alike; the pieces as
they were fetched stay in the document's ``meta["joined"]``.

A cut is only assumed where the text shows one, and when in doubt the paragraphs stay apart:
- the next paragraph starts with something no paragraph starts with: a comma or full stop though the sentence had not ended,
  or the closing quote of a quote that is still open;
- the paragraph ends with a comma, and the next one doesn't look new;
- the paragraph ends with a bare character, and either a quote is still open or the next one is short (what was left of a
  sentence) and doesn't look new. A paragraph without any punctuation must also stand between finished ones: headings, verse
  and lists come in rows, or at the top.
"Looks new": it starts with the same two characters as another paragraph of the chapter, as a character's name does. In a
chapter where bare endings are common they are how the author writes, and are no sign of a cut.
"""

from __future__ import annotations

import re
from collections import Counter
from dataclasses import replace
from typing import Sequence

from ...base.models import Block, SectionDoc
from ..edits import edited_blocks
from ..validation.patterns import IDEOGRAPH
from .source_text import without_junk

JOINED = "joined"                   # first block id -> the texts of the pieces

_CONTINUES = re.compile(r"^[，、。；：！？]")
_ENDED = re.compile(r"[，、。；：！？…][」』”’）》】]?$")
_PAIRS = {"」": "「", "』": "『", "”": "“", "’": "‘", "）": "（", "》": "《", "】": "【"}
_COMMA_END = re.compile(r"(?<![。！？…])，$")
_INNER = re.compile(r"[，。！？；…]")
_HEADING = re.compile(r"^\W*(?:第\s*[0-9０-９〇零一二三四五六七八九十百千两兩]+\s*[章節节回卷集]|\w{0,2}作者[：:])")
MIN_BLOCKS_FOR_STYLE = 8            # fewer paragraphs than this say nothing about the author's style
MAX_REST = 45                       # characters: the rest of a sentence is short, a paragraph after a forgotten full stop isn't
SURELY_REST = 12                    # as short as this it may start like another paragraph


def _starts_bare(text: str) -> bool:
    return bool(IDEOGRAPH.match(text))


def _ends_bare(text: str) -> bool:
    return bool(IDEOGRAPH.match(text[-1]))


def _is_open(text: str, closing: str) -> bool:
    return text.count(_PAIRS[closing]) > text.count(closing)


def cuts(texts: list[str], style_share: float = 0.15) -> list[bool]:
    """For each paragraph, whether it is the rest of the one before it. ``style_share``: with more bare endings than
    this share, they are the author's style."""
    texts = [t.strip() for t in texts]
    prose = [t for t in texts if IDEOGRAPH.search(t)]
    by_style = len(prose) >= MIN_BLOCKS_FOR_STYLE and sum(map(_ends_bare, prose)) > style_share * len(prose)
    starts = Counter(t.lstrip("「“『")[:2] for t in prose)

    def goes_on(head: str, rest: str, before: str) -> bool:
        if not IDEOGRAPH.search(head) or not IDEOGRAPH.search(rest) or _HEADING.match(head) or _HEADING.match(rest):
            return False
        if _CONTINUES.match(rest):
            return not _ENDED.search(head)
        if rest[0] in _PAIRS:
            return _is_open(head, rest[0])
        if not _starts_bare(rest):
            return False
        looks_new = len(rest) > SURELY_REST and starts[rest[:2]] > 1
        if _COMMA_END.search(head):
            return not looks_new
        if not _ends_bare(head) or by_style:
            return False
        if _is_open(head, "」") or _is_open(head, "”"):
            return True
        between_finished = bool(before) and not _ends_bare(before) and not _ends_bare(rest)
        return len(rest) <= MAX_REST and not looks_new and (bool(_INNER.search(head)) or between_finished)

    out: list[bool] = []
    head = before = ""              # the paragraph so far, with what was joined to it, and the one before it
    for text in texts:
        out.append(bool(head) and bool(text) and goes_on(head, text, before))
        if out[-1]:
            head += text
        else:
            head, before = text, head or before
    return out


def rejoined(doc: SectionDoc, style_share: float = 0.15, junk: Sequence[str] = ()) -> SectionDoc:
    """The document with its cut source paragraphs joined; the same document if there are none. A paragraph somebody
    corrected by hand is left alone, because the correction belongs to that paragraph's id. ``junk``: the site's own
    text (``source_text``), which is no part of a sentence. Joining what is already joined changes nothing."""
    while (joined := _join_once(doc, style_share, junk)) is not doc:
        doc = joined                # with fewer paragraphs, what counts as the author's style can change
    return doc


def _join_once(doc: SectionDoc, style_share: float, junk: Sequence[str]) -> SectionDoc:
    fixed = edited_blocks(doc)
    texts = {b.id: without_junk(b.text, junk).strip() for b in doc.source.blocks}
    groups: list[list[Block]] = []
    for b, is_rest in zip(doc.source.blocks, cuts(["" if i in fixed else t for i, t in texts.items()], style_share)):
        if is_rest:
            groups[-1].append(b)
        else:
            groups.append([b])
    if len(groups) == len(doc.source.blocks):
        return doc
    earlier = doc.meta.get(JOINED, {})
    pieces = {g[0].id: [p for b in g for p in earlier.get(b.id, [b.text])] for g in groups if len(g) > 1}
    source = tuple(g[0] if len(g) == 1 else Block(g[0].id, "".join(texts[b.id] for b in g)) for g in groups)
    kept = {i: p for i, p in earlier.items() if i in {b.id for b in source}}
    return replace(doc, source=replace(doc.source, blocks=source), meta={**doc.meta, JOINED: {**kept, **pieces}})
