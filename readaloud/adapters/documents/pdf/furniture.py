"""Page numbers, retrieval stamps and the small print beside them."""

from __future__ import annotations

import re
from typing import Sequence

from ....base.config import PdfSettings
from .model import Line, body_size

# A folio is a bare number, optionally in *matching* brackets or dashes. The
# bracket has to match: an earlier version accepted a stray closing paren, so
# a page whose last line was "1972)." lost the tail of that sentence.
_FOLIO = r"(?:\d{1,4}|[ivxlcdm]{1,7})"
ROMAN_OR_NUMBER = re.compile(
    rf"^\s*(?:{_FOLIO}\s*\.?|\[\s*{_FOLIO}\s*\]|\(\s*{_FOLIO}\s*\)"
    rf"|[-–—]\s*{_FOLIO}\s*[-–—])\s*$",
    re.IGNORECASE,
)


def in_margin(line: Line, page_h: float, cfg: PdfSettings) -> bool:
    return (
        line.y1 <= page_h * cfg.header_zone
        or line.y0 >= page_h * (1.0 - cfg.footer_zone)
    )


def mark_boilerplate(pages: Sequence[list[Line]], cfg: PdfSettings) -> None:
    patterns = []
    for pat in cfg.stamps:
        try:
            patterns.append(re.compile(pat, re.IGNORECASE))
        except re.error:
            continue
    if not patterns:
        return
    for lines in pages:
        for ln in lines:
            if ln.drop:
                continue
            if any(p.search(ln.text) for p in patterns):
                ln.drop = "boilerplate"


def mark_page_numbers(pages: Sequence[list[Line]], heights: Sequence[float], cfg: PdfSettings) -> None:
    for pno, lines in enumerate(pages):
        live = sorted((ln for ln in lines if not ln.drop), key=lambda l: l.y0)
        if len(live) < 2:
            continue
        # A folio is always the outermost line on the page. Checking every line
        # in the band would delete any body line that happens to look numeric.
        for ln in (live[0], live[-1]):
            if ln.drop or not in_margin(ln, heights[pno], cfg):
                continue
            if ROMAN_OR_NUMBER.match(ln.text):
                ln.drop = "page number"


def mark_margin_neighbours(pages: Sequence[list[Line]], heights: Sequence[float], cfg: PdfSettings) -> None:
    """Drop small type sharing a baseline with a running foot already dropped.

    A first page often carries a one-off foot such as "International
    Encyclopedia of the Social & Behavioral Sciences, 2nd edition" beside a
    DOI. The DOI matches a boilerplate pattern; the title beside it matches
    nothing and repeats nowhere, so it was read out mid-sentence. Being on the
    same line as known apparatus, in the margin band, in smaller type than the
    body, is enough to say it is apparatus too.
    """
    body = body_size(pages)
    for pno, lines in enumerate(pages):
        anchors = [
            ln for ln in lines
            if ln.drop in ("boilerplate", "running head/foot", "page number")
            and in_margin(ln, heights[pno], cfg)
        ]
        for ln in lines:
            if ln.drop or not in_margin(ln, heights[pno], cfg):
                continue
            if ln.size > body - 0.5:
                continue
            mid = (ln.y0 + ln.y1) / 2
            for a in anchors:
                if abs(mid - (a.y0 + a.y1) / 2) <= max(2.0, ln.size * 0.4):
                    ln.drop = a.drop
                    break
