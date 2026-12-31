"""Figures, and taking them, tables and their captions out of the text."""

from __future__ import annotations

import re
import statistics
from typing import Sequence

import pymupdf

from .grid_tables import find_grid_tables, find_ruled_tables
from .model import Frag
from .tables import find_tables

# A caption, a "continued" marker, or a source note: the apparatus around a
# table or figure, which is only dropped when it sits right beside one.
CAPTION = re.compile(
    r"^\s*(?:table|figure|fig\.|exhibit|chart|plate)\s+[\dIVXivx]+(?:[.:\-–]\d+)*\b",
    re.IGNORECASE,
)
CONTINUED = re.compile(r"^\s*\(?\s*(?:table\s+)?continue[sd]?\s*\)?\s*$", re.IGNORECASE)
TABLE_NOTE = re.compile(
    r"^\s*(?:notes?|sources?|adapted\s+from|reprinted\s+from)\s*[:.]", re.IGNORECASE
)
FIGURE_MAX_AREA = 0.6      # of the page: bigger is a frame or a scanned page


def _find_figures(page: pymupdf.Page, raw: dict, frags: Sequence[Frag]) -> list[tuple]:
    """Areas of drawn or pasted-in artwork whose text is labels, not prose.

    A diagram is drawn as vector paths, and PyMuPDF clusters those into one
    rectangle per figure. The words inside it are its labels -- "Self-",
    "Universalism", "direction" -- and read out in reading order they are
    nonsense. But a box drawn round a paragraph is also a cluster of paths, so
    an area only counts as a figure if its text is mostly short.
    """
    area = page.rect.width * page.rect.height
    rects: list[tuple] = []
    try:
        rects.extend(tuple(r) for r in page.cluster_drawings())
    except Exception:
        pass
    for block in raw.get("blocks", []):
        if block.get("type", 0) == 1:
            rects.append(tuple(block.get("bbox", (0, 0, 0, 0))))

    def small(r: tuple) -> bool:
        return (r[2] - r[0] < page.rect.width * 0.15
                or r[3] - r[1] < page.rect.height * 0.06)

    figures = []
    for x0, y0, x1, y1 in rects:
        w, h = x1 - x0, y1 - y0
        if small((x0, y0, x1, y1)):
            continue
        if w * h > area * FIGURE_MAX_AREA:
            continue          # a page frame, or the image of a scanned page
        # Pieces too small to be figures themselves, drawn against this one,
        # are part of it: a flowchart's brackets down its side, and the
        # "12 dupl." beside them, were read out in the middle of a sentence.
        for r in rects:
            if small(r) and (
                r[0] <= x1 + 6 and x0 <= r[2] + 6 and r[1] <= y1 + 6 and y0 <= r[3] + 6
            ):
                x0, y0 = min(x0, r[0]), min(y0, r[1])
                x1, y1 = max(x1, r[2]), max(y1, r[3])
        inside = [
            f for f in frags if x0 - 1 <= f.cx <= x1 + 1 and y0 - 1 <= f.cy <= y1 + 1
        ]
        if not inside:
            continue
        # Labels run a word or two; a boxed quotation or an author's
        # biography runs several to a line, however narrow the box.
        if statistics.mean(len(f.text.split()) for f in inside) >= 3.5:
            continue          # a text box
        figures.append((x0, y0, x1, y1))
    return figures


def _captions(frags: Sequence[Frag], regions: Sequence[tuple]) -> list[Frag]:
    """The caption, "(continued)" and source note belonging to each region.

    Only text right beside a table or figure qualifies, so a sentence that
    happens to begin "Figure 1 shows ..." in the body is never touched. A
    caption runs on for as long as lines of the same type follow closely.
    """
    found: list[Frag] = []
    ordered = sorted(frags, key=lambda f: (f.y0, f.x0))
    sizes = [f.size for f in frags if f.text.strip()]
    body = statistics.median(sizes) if sizes else 10.0
    for x0, y0, x1, y1 in regions:
        def beside(f: Frag) -> bool:
            if f.x1 < x0 - 10 or f.x0 > x1 + 10:
                return False
            reach = f.size * 4
            return -reach <= y0 - f.y1 <= reach or -reach <= f.y0 - y1 <= reach

        for f in ordered:
            if f in found or not beside(f):
                continue
            text = f.text.strip()
            label = CAPTION.match(text)
            if label and not (
                f.size <= body - 0.4 or f.bold
                or re.match(r"\s*(?:[.:|—–-]|$)", text[label.end():])
            ):
                # "Table 37.1 gives a very simple example" is the sentence
                # that introduces a table, not its caption. Captions are set
                # small or bold, or punctuated after the number.
                label = None
            # An unnumbered caption ("Potential outcomes of the Rosemary
            # scenario.") has no label to know it by. It is set small, and
            # directly under the table, inside its width.
            unlabelled = (
                f.size <= body * 0.85
                and 0 <= f.y0 - y1 <= f.size * 2.5
                and f.x0 >= x0 - 10 and f.x1 <= x1 + 10
            )
            if not (
                label or unlabelled or CONTINUED.match(text) or TABLE_NOTE.match(text)
            ):
                continue
            caption = [f]
            for g in ordered:
                if g is f or g in caption:
                    continue
                if g.x1 < x0 - 10 or g.x0 > x1 + 10:
                    continue
                if g.y0 < f.y0 and abs(g.cy - f.cy) > max(2.0, g.size * 0.45):
                    continue          # above the caption, not part of it
                if (
                    abs(g.size - f.size) > 0.6
                    and g.x0 > max(c.x1 for c in caption) + g.size
                ):
                    # Prose running on beside a narrow caption, not under it:
                    # it cut that caption short, and "scenario." was read
                    # in the middle of the word "Rose-mary".
                    continue
                last = caption[-1]
                same_row = abs(g.cy - last.cy) <= max(2.0, g.size * 0.45)
                # Line boxes may overlap a little: a superscript in "(n =
                # 21)" pushed one up past the foot of the line above, and
                # the rest of that map's caption was read out.
                follows = (
                    g.cy > last.cy
                    and -g.size * 0.4 <= g.y0 - last.y1 <= g.size * 0.8
                )
                if not (same_row or follows) or abs(g.size - f.size) > 0.6:
                    break
                caption.append(g)
            if not (label or CONTINUED.match(text) or TABLE_NOTE.match(text)) and (
                sum(len(c.text.split()) for c in caption) > 40
            ):
                continue          # a paragraph in small type, not a caption
            found.extend(c for c in caption if c not in found)
    return found


def strip_figures_and_tables(frags: list[Frag], page: pymupdf.Page, raw: dict) -> tuple:
    """Split fragments into (kept, [(frag, reason), ...])."""
    removed: list[tuple] = []

    def take(regions: Sequence[tuple], reason: str, pool: list[Frag]) -> list[Frag]:
        keep = []
        for f in pool:
            if any(x0 - 1 <= f.cx <= x1 + 1 and y0 - 1 <= f.cy <= y1 + 1
                   for x0, y0, x1, y1 in regions):
                removed.append((f, reason))
            else:
                keep.append(f)
        return keep

    # Every detector sees the whole page, and where they find the same table
    # their finds are merged. On a table of sentences the general one takes
    # only scattered rows; on others it reaches the title rows the labelled
    # grid stops short of. Each sees parts of the table the others miss.
    found: list[tuple] = []
    candidates = (
        find_grid_tables(frags) + find_tables(frags, page.rect.width)
        + find_ruled_tables(page, frags)
    )
    for rect, members in candidates:
        for k, (other, others) in enumerate(found):
            if (rect[0] < other[2] and other[0] < rect[2]
                    and rect[1] < other[3] and other[1] < rect[3]):
                union = (min(rect[0], other[0]), min(rect[1], other[1]),
                         max(rect[2], other[2]), max(rect[3], other[3]))
                seen = {id(f) for f in others}
                found[k] = (union, others + [f for f in members if id(f) not in seen])
                break
        else:
            found.append((rect, members))
    tables = [rect for rect, _ in found]
    cells = {id(f) for _, members in found for f in members}
    removed.extend((f, "table") for f in frags if id(f) in cells)
    frags = [f for f in frags if id(f) not in cells]
    figures = _find_figures(page, raw, frags)
    frags = take(figures, "figure", frags)

    around = set(map(id, _captions(frags, tables + figures)))
    kept = []
    for f in frags:
        (removed.append((f, "caption")) if id(f) in around else kept.append(f))

    return kept, removed
