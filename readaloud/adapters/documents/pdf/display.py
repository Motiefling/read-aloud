"""Text in display type: pull-quotes, which repeat the article and are dropped, and the standfirst, which is kept."""

from __future__ import annotations

import collections
import re
import statistics
from typing import Sequence

from .model import Frag, Line, body_size, body_type

PULL_QUOTE_SIZE = 1.6      # of the page's body type
STANDFIRST_SIZE = 1.25     # of the page's body type
DISPLAY_SIZE = 1.2         # of the body type: display type, for pull-quotes
REPEATED_SHARE = 0.6       # of a passage's word triples found in the body


def find_pull_quotes(frags: Sequence[Frag]) -> list[Frag]:
    """Pull-quotes set in display type with the body text running beside them.

    Most pull-quotes sit in a narrow band of their own and are caught as
    margin notes when the columns are worked out. Some do not: the ACM Code
    sets them in a box that starts in the margin and reaches into the text
    column, so each line straddles the gutter and is taken for a full-width
    line. Every one of those then cuts the page into a fresh region, and the
    paragraph wrapped round the box is read in pieces with the quote's lines
    between them.

    So they are recognised by their type instead, before columns are worked
    out: a short block of several lines, much larger than the body, with body
    text on the same rows beside it. A heading or a title has nothing beside
    it, and a section number in the margin is a single short line.
    """
    sizes = [f.size for f in frags if f.text.strip()]
    if len(sizes) < 12:
        return []
    body = statistics.median(sizes)
    blocks: dict[int, list[Frag]] = collections.defaultdict(list)
    for f in frags:
        if f.text.strip():
            blocks[f.block].append(f)

    found: list[Frag] = []
    for number, members in blocks.items():
        if len(members) < 2:
            continue
        if statistics.median(f.size for f in members) < body * PULL_QUOTE_SIZE:
            continue
        words = sum(len(f.text.split()) for f in members)
        if not 3 <= words <= 25:
            continue
        x0 = min(f.x0 for f in members)
        x1 = max(f.x1 for f in members)
        y0 = min(f.y0 for f in members)
        y1 = max(f.y1 for f in members)
        beside = [
            g for g in frags
            if g.block != number and abs(g.size - body) <= 1.5
            and g.y0 < y1 and g.y1 > y0 and (g.x0 >= x1 or g.x1 <= x0)
        ]
        if len(beside) >= 3:
            found.extend(members)
    return found


def find_standfirst(frags: Sequence[Frag], page_no: int) -> list[Frag]:
    """The standfirst on an article's opening page, when text runs beside it.

    A magazine sets a sentence or two summing the article up between its
    title and its opening paragraph, in display type of its own. Usually it
    stands alone and reads in order, but Communications of the ACM sets it in
    a narrow italic block with the introduction wrapped round it, the two on
    the same rows. Read as one band, the page alternated between them a line
    at a time, and the block's lines crossing no gutter hid the columns below.

    It is not a pull-quote, though it looks like one: it repeats nothing, so
    it is kept and read once, before the text beside it. Told apart by where
    it sits: the opening page, above the first line of body type.
    """
    if page_no != 0:
        return []
    live = [f for f in frags if f.text.strip()]
    if len(live) < 12:
        return []
    body = body_type(live)
    first_body = min((f.y0 for f in live if abs(f.size - body) <= 0.6), default=None)
    if first_body is None:
        return []
    # Grouped by style rather than by PyMuPDF's blocks, which broke this one
    # into three: a line joins the group above it when it is set in the same
    # type, a line's height below, overlapping it across the page.
    groups: list[list[Frag]] = []
    for f in sorted(live, key=lambda f: (f.y0, f.x0)):
        for group in groups:
            last = group[-1]
            if (
                abs(f.size - last.size) <= 0.3 and f.italic == last.italic
                and 0 <= f.y0 - last.y1 <= f.size * 0.8
                and f.x0 < last.x1 and last.x0 < f.x1
            ):
                group.append(f)
                break
        else:
            groups.append([f])

    for members in groups:
        if len(members) < 3:
            continue
        size = statistics.median(f.size for f in members)
        if size < body * STANDFIRST_SIZE:
            continue
        if not 3 <= sum(len(f.text.split()) for f in members) <= 40:
            continue
        x0 = min(f.x0 for f in members)
        x1 = max(f.x1 for f in members)
        y0 = min(f.y0 for f in members)
        y1 = max(f.y1 for f in members)
        if y1 > first_body:
            continue
        beside = [
            g for g in live
            if g.y0 < y1 and g.y1 > y0 and (g.x0 >= x1 or g.x1 <= x0)
        ]
        if len(beside) < 3:
            continue
        # Set apart from its neighbours by its type, or it is just the
        # first lines of the text beside it, broken into a block of its own.
        italic = sum(f.italic for f in members) * 2 > len(members)
        italic_beside = sum(g.italic for g in beside) * 2 > len(beside)
        size_beside = statistics.median(g.size for g in beside)
        if italic != italic_beside or abs(size - size_beside) >= 0.5:
            return members
    return []


def mark_repeated_display(pages: Sequence[list[Line]]) -> None:
    """Drop pull-quotes that stand alone, recognised by repeating the text.

    find_pull_quotes catches a quote with body text beside it. One set across
    the full width of the page, between the columns' last lines and their
    next, has nothing beside it and reads as a paragraph of its own -- and
    there it fell between "mini-" and "mal", in the middle of a word. What
    makes it a pull-quote is that it repeats a sentence from the article,
    lightly edited ("whether" for "if"), so it is matched by its word triples.
    A title, an introduction or a standfirst set in display type repeats
    nothing, and is kept.
    """
    body = body_size(pages)

    def words(text: str) -> list[str]:
        return re.findall(r"[a-z0-9']+", text.lower().replace("’", "'"))

    def triples(ws: list[str]) -> set:
        return {tuple(ws[i:i + 3]) for i in range(len(ws) - 2)}

    passages: list[list[Line]] = []
    running: list[str] = []
    # The title comes before any body text, and its words recur in the
    # article as a matter of course; it was being dropped as a pull-quote.
    started = False
    for lines in pages:
        current: list[Line] = []
        for ln in lines:
            if ln.drop or not ln.text.strip():
                continue
            if ln.size >= body * DISPLAY_SIZE:
                if not started:
                    continue
                if current and current[-1].column != ln.column:
                    passages.append(current)
                    current = []
                current.append(ln)
                continue
            if current:
                passages.append(current)
                current = []
            if abs(ln.size - body) <= 1.0:
                started = True
                text = ln.text.strip()
                # Join hyphenated breaks so the triples match across them.
                if running and running[-1].endswith("-"):
                    running[-1] = running[-1][:-1] + text
                else:
                    running.append(text)
        if current:
            passages.append(current)

    known = triples(words(" ".join(running)))
    for passage in passages:
        ws = words(" ".join(ln.text for ln in passage))
        if len(ws) < 8:
            continue
        grams = triples(ws)
        if len(grams & known) >= len(grams) * REPEATED_SHARE:
            for ln in passage:
                ln.drop = "margin note"
