"""Running heads and feet, found because they come back on many pages."""

from __future__ import annotations

import collections
import re
import statistics
from typing import Sequence

from ....base.config import PdfSettings
from .furniture import in_margin
from .model import LAYOUT_DROPS, Line, PRINTED_APPARATUS


def _normalise_for_repeat(text: str) -> str:
    t = re.sub(r"\d+", "#", text.lower())
    t = re.sub(r"[^a-z#]+", " ", t)
    # The folio beside a running head is merged into its line on some pages
    # and not others, depending on how close the producer set it. Counted
    # separately, "6 ACM Code of Ethics" and "ACM Code of Ethics" each fell
    # short of the threshold and the head was read out on half the pages.
    return " ".join(t.split()).strip(" #")


def _pages_needed(found: set, page_count: int, threshold: float, floor: int) -> int:
    """How many pages a running head must appear on to count as one.

    A book's running heads alternate: the author's name on the left page, the
    title on the right. Each is then on half the pages at most, so one seen
    only on pages of one side is judged against that side's page count.
    """
    total = page_count
    if len(found) >= 3 and len({p % 2 for p in found}) == 1:
        total = sum(1 for p in range(page_count) if p % 2 == min(found) % 2)
    return max(floor, int(round(total * threshold)))


def mark_repeats(pages: Sequence[list[Line]], heights: Sequence[float], cfg: PdfSettings) -> None:
    """Flag lines that recur in the header/footer band on many pages."""
    if len(pages) < 3:
        return

    # Count every copy still printed on the page, whatever already claimed
    # it: a foot that sat in a side band on one page was dropped there as a
    # margin note, and missing that page left it one short of the threshold,
    # so it was read out on all the others.
    seen: dict[str, set] = collections.defaultdict(set)
    for pno, lines in enumerate(pages):
        for ln in lines:
            if not in_margin(ln, heights[pno], cfg):
                continue
            key = _normalise_for_repeat(ln.text)
            if len(key) >= 4:
                seen[key].add(pno)

    repeated = {
        k for k, v in seen.items()
        if len(v) >= _pages_needed(v, len(pages), cfg.repeat_threshold, 2)
    }
    if not repeated:
        return
    for pno, lines in enumerate(pages):
        for ln in lines:
            if ln.drop or not in_margin(ln, heights[pno], cfg):
                continue
            if _normalise_for_repeat(ln.text) in repeated:
                ln.drop = "running head/foot"


def mark_fuzzy_repeats(pages: Sequence[list[Line]], heights: Sequence[float], cfg: PdfSettings) -> None:
    """Catch running heads that are spelled differently on each page.

    OCR reads the same header slightly differently every time -- "Simon
    Schaffer" comes back as "Swmon Schaffer" on one page in three -- so exact
    text matching misses it, and the positional detector is thrown off by the
    stray marks OCR finds in the margins. Comparing the *set of words* instead
    tolerates both. Kept deliberately narrow: only short lines inside the
    header/footer band, and only when the group spans as many pages as the
    exact matcher would demand.
    """
    if len(pages) < 4:
        return

    # Copies the exact matcher already took still count towards the pages a
    # head is seen on, as they do there. Where a page set the head and the
    # journal's name close enough to read as one line, that line matched
    # nothing exactly, and on its own it was two pages short of a group.
    entries = []
    for pno, lines in enumerate(pages):
        for ln in lines:
            if ln.drop not in (None, "running head/foot"):
                continue
            if not in_margin(ln, heights[pno], cfg):
                continue
            text = ln.text.strip()
            if len(text) > 70:
                continue                     # too long to be a running head
            tokens = set(re.findall(r"[a-z]{4,}", text.lower()))
            if len(tokens) >= 2:
                entries.append((pno, ln, tokens))

    claimed = [False] * len(entries)

    for i, (_, _, tokens_i) in enumerate(entries):
        if claimed[i]:
            continue
        cluster = [i]
        for j in range(i + 1, len(entries)):
            if claimed[j]:
                continue
            tokens_j = entries[j][2]
            union = len(tokens_i | tokens_j)
            if union and len(tokens_i & tokens_j) / union >= 0.55:
                cluster.append(j)
        found = {entries[k][0] for k in cluster}
        if len(found) < _pages_needed(found, len(pages), cfg.repeat_threshold, 3):
            continue
        for k in cluster:
            claimed[k] = True
            line = entries[k][1]
            if not line.drop:
                line.drop = "running head/foot"


def mark_positional_repeats(pages: Sequence[list[Line]], heights: Sequence[float], cfg: PdfSettings) -> None:
    """Catch running heads whose *text* changes from page to page.

    Textbooks typically set the section title as the running head, so it reads
    "3.2 A More General Learning Model" on one spread and "3.3 Summary" on the
    next. No text repeats often enough for the text-based detector, but the
    *position* repeats exactly. A line qualifies here only if it also looks
    like a running head: short, and separated from the body by a gap noticeably
    larger than the page's normal line spacing.
    """
    if len(pages) < 3:
        return

    max_head_chars = 70          # a running head longer than this is not one

    candidates: list[tuple] = []
    for pno, lines in enumerate(pages):
        # A table taken out still occupied the page: without it, a page that
        # was nearly all table looks as if its running head were the body.
        # So did a running head the exact matcher already took: without it,
        # the section heading below looks like the head, and on a document
        # that opens most pages with one, every heading went.
        live = sorted(
            (
                ln for ln in lines
                if not ln.drop or ln.drop in LAYOUT_DROPS + PRINTED_APPARATUS
            ),
            key=lambda l: l.y0,
        )
        if len(live) < 3:
            continue
        gaps = [b.y0 - a.y0 for a, b in zip(live, live[1:]) if 0 < b.y0 - a.y0 < 60]
        if not gaps:
            continue
        median_gap = statistics.median(gaps)
        h = heights[pno]
        head_limit = h * cfg.header_zone
        foot_limit = h * (1.0 - cfg.footer_zone)

        # A running head is the block of short lines at the very top of the
        # page, separated from the body by a gap wider than normal leading --
        # and the gap must be measured against a real neighbouring line. The
        # first line on a page has nothing above it and the last has nothing
        # below; treating those as infinitely isolated made every page's last
        # line of body text look like a running foot.
        # Where the head is already known, the block ends at the gap under
        # it: the heading after that is body, however short.
        def known_gap(known: Line, other: Line) -> bool:
            return (
                known.drop in PRINTED_APPARATUS
                and abs(other.y0 - known.y0) >= median_gap * 1.8
            )

        head = 0
        while (
            head < len(live)
            and live[head].y1 <= head_limit
            and len(live[head].text.strip()) <= max_head_chars
            and not (head and known_gap(live[head - 1], live[head]))
        ):
            head += 1
        # On a page of narrow columns the header band also holds the first few
        # lines of each column, all of them short. A running head is a line
        # or two, never a block that size.
        if head > 4:
            head = 0
        # Lines already removed shape the block but do not vote: counting
        # them swelled the group of heads near the top until a first page's
        # title, a few points lower, was swept into it.
        if 0 < head < len(live) and live[head].y0 - live[head - 1].y0 >= median_gap * 1.8:
            for ln in live[:head]:
                if not ln.drop:
                    candidates.append((pno, ln))

        foot = len(live)
        while (
            foot > 0
            and live[foot - 1].y0 >= foot_limit
            and len(live[foot - 1].text.strip()) <= max_head_chars
            and not (foot < len(live) and known_gap(live[foot], live[foot - 1]))
        ):
            foot -= 1
        if len(live) - foot > 4:
            foot = len(live)
        if 0 < foot < len(live) and live[foot].y0 - live[foot - 1].y0 >= median_gap * 1.8:
            for ln in live[foot:]:
                if not ln.drop:
                    candidates.append((pno, ln))

    # Group by proximity rather than by a fixed grid. OCR places the same
    # running head a few points differently on each page, and a grid boundary
    # falling inside that jitter splits one head into two groups, so neither
    # reaches the threshold and every other page keeps its header.
    candidates.sort(key=lambda pair: pair[1].y0)
    tolerance = max(6.0, (statistics.median(heights) if heights else 800.0) * 0.015)
    groups: list[list[tuple]] = []
    for entry in candidates:
        if groups and entry[1].y0 - groups[-1][-1][1].y0 > tolerance:
            groups.append([])
        elif not groups:
            groups.append([])
        groups[-1].append(entry)

    need = max(3, int(round(len(pages) * cfg.repeat_threshold)))
    for members in groups:
        if len({pno for pno, _ in members}) < need:
            continue
        if statistics.median([len(ln.text.strip()) for _, ln in members]) > max_head_chars:
            continue                      # too much text to be a running head
        for _, ln in members:
            if not ln.drop:
                ln.drop = "running head/foot"
