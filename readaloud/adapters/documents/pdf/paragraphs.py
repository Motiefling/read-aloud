"""Lines into paragraphs, across columns and pages, up to the list of references."""

from __future__ import annotations

import collections
import re
import statistics
from typing import Sequence

from ....base.config import PdfSettings
from .model import Line, Paragraph, REFERENCE_HEADINGS, SENTENCE_END, text_margin
from .words import join

# The start of a numbered or bulleted list item. Deliberately narrow: "(1)"
# and dashes are left out, because prose wraps onto those often enough.
LIST_ITEM = re.compile(r"^\s*(?:\d{1,2}[.)]|[•▪◦●■‣∙])\s+\S")


def _is_heading(text: str, size: float, bold: bool, body: float) -> bool:
    stripped = text.strip()
    if not stripped or len(stripped) > 95:
        return False
    if stripped[-1] in ".,;:":
        return False
    words = stripped.split()
    if len(words) > 14:
        return False
    if size >= body + 0.8:
        return True
    if bold and len(words) <= 12:
        return True
    if stripped.isupper() and 1 < len(words) <= 10:
        return True
    return (
        len(words) <= 12
        and bool(re.match(r"^(?:[ivxlcdm]{1,6}|\d+(?:\.\d+)*)\s+\S", stripped, re.I))
    )


def _shouted(text: str) -> bool:
    """Set in capitals: a heading or running head, never the start of a
    sentence that carries on below -- even when OCR has misspelled it past
    recognition ("VALT.JE SENSmVE DESIGN AND INFORMATION SYSTEMS 357")."""
    letters = [c for c in text if c.isalpha()]
    return len(letters) >= 6 and sum(c.isupper() for c in letters) >= len(letters) * 0.7


def blocks_are_paragraphs(pages: Sequence[list[Line]]) -> bool:
    """Whether PyMuPDF's blocks track paragraphs in this particular PDF.

    Some producers emit one block per paragraph, which is a useful signal;
    others emit one block per line, where honouring block boundaries would
    shatter every paragraph. Measure rather than assume.
    """
    counts: collections.Counter = collections.Counter()
    for pno, lines in enumerate(pages):
        for ln in lines:
            if not ln.drop:
                counts[(pno, ln.block)] += 1
    if not counts:
        return False
    multi = sum(1 for v in counts.values() if v > 1)
    return multi / len(counts) >= 0.35


def build_paragraphs(lines: list[Line], body: float, use_blocks: bool = True) -> list[Paragraph]:
    live = [ln for ln in lines if not ln.drop and ln.text.strip()]
    if not live:
        return []

    gaps = [
        b.y0 - a.y0
        for a, b in zip(live, live[1:])
        if a.column == b.column and 0 < b.y0 - a.y0 < 60
    ]
    median_gap = statistics.median(gaps) if gaps else 12.0

    col_right: dict[int, float] = {}
    for col in {ln.column for ln in live}:
        col_right[col] = text_margin([ln.x1 for ln in live if ln.column == col])

    paras: list[Paragraph] = []
    cur: list[Line] = []

    def flush() -> None:
        if not cur:
            return
        text = cur[0].text.rstrip()
        for nxt in cur[1:]:
            piece = nxt.text.strip()
            if not piece:
                continue
            text = join(text, piece)
        text = " ".join(text.split())
        if text:
            kind = (
                "heading"
                if len(cur) == 1 and _is_heading(text, cur[0].size, cur[0].bold, body)
                else "body"
            )
            paras.append(Paragraph(text=text, kind=kind, page=cur[0].page))
        cur.clear()

    for ln in live:
        if not cur:
            cur.append(ln)
            continue
        prev = cur[-1]
        indent = median_gap * 0.55
        in_item = bool(LIST_ITEM.match(cur[0].text))
        # "6) and documents" closing an "(n =" the line above left open is
        # the rest of a sentence, not item 6 of a list.
        so_far = "".join(c.text for c in cur)
        is_item = bool(LIST_ITEM.match(ln.text)) and not (
            re.match(r"\s*\d{1,2}\)", ln.text) and so_far.count("(") > so_far.count(")")
        )

        if ln.column != prev.column:
            # A sentence carries on from the foot of one column to the top of
            # the next; breaking there leaves a pause mid-sentence.
            new_para = not (
                not ln.margin and not prev.margin
                and abs(ln.size - prev.size) <= 1.0
                and not SENTENCE_END.search(prev.text.rstrip())
                and ln.text.lstrip()[:1].islower()
            )
        elif is_item:
            new_para = True                     # the next item of a list
        elif use_blocks and ln.block != prev.block:
            new_para = True                     # PyMuPDF block boundary
        elif ln.y0 - prev.y0 > median_gap * 1.5 * max(
            1.0, min(ln.size, prev.size) / body if body else 1.0
        ):
            # Extra leading -- measured against the type's own size. An
            # introduction set at 15pt over 11.5pt body text is leaded in
            # proportion, and broke into a paragraph at nearly every line.
            new_para = True
        elif abs(ln.size - prev.size) > 1.0:
            new_para = True                     # change of type size
        elif in_item and cur[0].x0 < ln.x0 <= cur[0].x0 + ln.size * 3:
            # A list item's second line hangs under its text, to the right of
            # the number or bullet: that is a continuation, not an indent.
            new_para = prev.x1 < col_right.get(prev.column, prev.x1) - indent * 2
        elif ln.x0 > prev.x0 + indent:
            # A first-line indent is a step to the right of the line above,
            # not of the page margin -- an entire indented block quotation
            # would otherwise break into one paragraph per line.
            new_para = True
        elif prev.x1 < col_right.get(prev.column, prev.x1) - indent * 2:
            new_para = True                     # previous line ran short
        else:
            new_para = False

        # Whatever the layout suggests, a paragraph does not end mid-sentence
        # and resume in lower case on the next line: "embodied in the ma-" /
        # "chinery of the automatic system". OCR in particular reports odd
        # blocks and ragged left edges that would otherwise break there.
        if (
            new_para and ln.column == prev.column
            and abs(ln.size - prev.size) <= 1.0
            and ln.y0 - prev.y0 <= median_gap * 2.5
            and not SENTENCE_END.search(prev.text.rstrip())
            and ln.text.lstrip()[:1].islower()
            and not LIST_ITEM.match(ln.text)
            and not _shouted(prev.text)
        ):
            new_para = False

        if new_para:
            flush()
        cur.append(ln)
    flush()
    return paras


def merge_across_pages(paras: list[Paragraph]) -> list[Paragraph]:
    out: list[Paragraph] = []
    for p in paras:
        if (
            out
            and p.kind == "body"
            and out[-1].kind == "body"
            and out[-1].page != p.page
            and not SENTENCE_END.search(out[-1].text)
            and (
                p.text[:1].islower() or p.text[:1] in "“\"("
                # A page that turns inside a citation, "(Anderson and" /
                # "Anderson 2015; ...)", is still mid-sentence, whatever the
                # next page starts with.
                or out[-1].text.count("(") > out[-1].text.count(")")
            )
        ):
            out[-1].text = join(out[-1].text, p.text)
            continue
        out.append(p)
    return out


def cut_references(paras: list[Paragraph], cfg: PdfSettings) -> list[Paragraph]:
    if not paras:
        return paras
    # How far through the document, by paragraphs or by words, whichever
    # comes first. A paper with a hundred-odd references, each a short
    # paragraph, has its "References" heading barely a third of the way
    # through by count, though most of its words are behind it.
    start = int(len(paras) * cfg.references_after)
    total = sum(len(p.text.split()) for p in paras)
    words = 0
    for i, p in enumerate(paras[:start]):
        if words >= total * cfg.references_after:
            start = i
            break
        words += len(p.text.split())
    for i in range(start, len(paras)):
        if len(paras[i].text.split()) <= 5 and REFERENCE_HEADINGS.match(paras[i].text):
            return paras[:i]
    return paras
