"""Footnotes, and the big initials that open a chapter."""

from __future__ import annotations

import collections
import statistics
from typing import Sequence

import pymupdf

from ....base.config import PdfSettings
from .model import Line, REFERENCE_HEADINGS


def _footnote_rules(page: pymupdf.Page) -> list[float]:
    """y of short horizontal rules low on the page -- footnote separators."""
    ys: list[float] = []
    h, w = page.rect.height, page.rect.width
    try:
        drawings = page.get_drawings()
    except Exception:
        return ys
    for d in drawings:
        r = d.get("rect")
        if r is None:
            continue
        if r.height <= 2.5 and 0.10 * w <= r.width <= 0.62 * w and r.y0 > 0.45 * h:
            ys.append(r.y0)
    return ys


def mark_footnotes(
    doc: pymupdf.Document, pages: Sequence[list[Line]],
    heights: Sequence[float], body: float,
    cfg: PdfSettings,
) -> None:
    """Drop small-type matter anchored to the bottom of the page.

    Requiring the small-type run to reach the *last* line in its column is what
    keeps indented block quotations -- also set small, but sitting mid-page --
    out of the firing line.
    """
    threshold = body - cfg.footnote_size_delta
    for pno, lines in enumerate(pages):
        live = [ln for ln in lines if not ln.drop]
        if not live:
            continue
        h = heights[pno]
        rules = _footnote_rules(doc.load_page(pno))

        by_col: dict[int, list[Line]] = collections.defaultdict(list)
        for ln in live:
            by_col[ln.column].append(ln)

        for col_lines in by_col.values():
            col_lines.sort(key=lambda l: l.y0)
            col_gaps = [
                b.y0 - a.y0 for a, b in zip(col_lines, col_lines[1:])
                if 0 < b.y0 - a.y0 < 60
            ]
            median_gap = statistics.median(col_gaps) if col_gaps else 12.0
            cut = len(col_lines)

            # Walk up from the bottom while the type stays small.
            i = len(col_lines) - 1
            while i >= 0:
                ln = col_lines[i]
                if ln.size <= threshold and ln.y0 > h * 0.45:
                    cut, i = i, i - 1
                else:
                    break

            # Small type at the foot of the page is not enough on its own:
            # textbooks set examples, proofs and displayed maths smaller too,
            # and swallowing those silently loses the end of a sentence. A real
            # footnote is also *detached* from the body, by a wider-than-normal
            # gap or by a separator rule.
            if 0 < cut < len(col_lines):
                gap = col_lines[cut].y0 - col_lines[cut - 1].y0
                ruled = any(
                    col_lines[cut - 1].y0 < y <= col_lines[cut].y0 + 1.0 for y in rules
                )
                if gap < median_gap * 1.6 and not ruled:
                    cut = len(col_lines)
            elif cut == 0 and not (
                # ...unless it is not a column at all, but the band a
                # first page's affiliation note runs across under both
                # columns: below everything else on the page.
                col_lines[0].y0 > h * 0.6
                and all(
                    other.y1 <= col_lines[0].y0 for other in live
                    if other.column != col_lines[0].column
                )
            ):
                cut = len(col_lines)      # a whole column of small type is content

            # A separator rule is a stronger signal, but only trust it when the
            # text under it really is set smaller than the body.
            for y in rules:
                below = [j for j, ln in enumerate(col_lines) if ln.y0 >= y - 1.0]
                if not below:
                    continue
                if statistics.median([col_lines[j].size for j in below]) <= body - 0.4:
                    cut = min(cut, below[0])

            # A reference list starting at the foot of a column is small type
            # under a rule, too, but it is not a footnote. Dropped as one, it
            # took its "References" heading with it, the reference cutter had
            # nothing to find, and the rest of the list was read out.
            if any(
                REFERENCE_HEADINGS.match(ln.text) for ln in col_lines[cut:]
            ):
                cut = len(col_lines)

            for ln in col_lines[cut:]:
                ln.drop = "footnote"


def merge_drop_caps(pages: Sequence[list[Line]], body: float) -> None:
    """Glue an oversized initial capital onto the text it belongs to."""
    for lines in pages:
        live = [ln for ln in lines if not ln.drop]
        for idx, ln in enumerate(live):
            txt = ln.text.strip()
            if len(txt) > 2 or not txt[:1].isalpha() or ln.size < body * 1.7:
                continue
            for nxt in live[idx + 1:]:
                if nxt.column != ln.column or nxt.drop:
                    continue
                # The drop cap straddles the first few lines of its paragraph.
                if nxt.y0 <= ln.y1 + 1.0:
                    nxt.text = txt + nxt.text.lstrip()
                    nxt.y0 = min(nxt.y0, ln.y0)
                    nxt.x0 = min(nxt.x0, ln.x0)
                    ln.drop = "drop cap"
                break
