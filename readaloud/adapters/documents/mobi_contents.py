"""The contents page of a MOBI book: links to places in the text, given as positions in bytes.

It is worth following. Kindle books name their chapters there in full, and publishers move the pages in front of the story
to the end of the file, so only the contents knows the order. The text is cut at page breaks and at the places it
links to."""

from __future__ import annotations

import re
from bisect import bisect_right
from dataclasses import dataclass

PAGE_BREAK = re.compile(rb"<\s*mbp:pagebreak[^>]*>", re.IGNORECASE)
_LINK = re.compile(rb"<a\s[^>]*?filepos\s*=\s*[\"']?0*(\d+)[^>]*>(.*?)</a\s*>", re.IGNORECASE | re.DOTALL)
_TOC = re.compile(rb"<reference\s(?=[^>]*type\s*=\s*[\"']?toc)[^>]*?filepos\s*=\s*[\"']?0*(\d+)", re.IGNORECASE)
_ENOUGH = 3                    # links: fewer say nothing about a book
_NEAR = 2000                   # bytes: a link just behind a page break means that page


@dataclass
class Part:
    start: int
    raw: bytes
    names: list[tuple[int, bytes]]       # (place in the contents, what it is called there)


def _links(raw: bytes, starts: list[int]) -> list[tuple[int, bytes]]:
    """(position, name) in the order of the contents page."""
    pages: dict[int, list[tuple[int, bytes]]] = {}
    for m in _LINK.finditer(raw):
        pages.setdefault(bisect_right(starts, m.start()) - 1, []).append((int(m[1]), m[2]))
    toc = _TOC.search(raw)
    page = bisect_right(starts, int(toc[1])) - 1 if toc else -1
    found = pages.get(page, [])
    return found if len({p for p, _ in found}) >= _ENOUGH else []


def parts_of(raw: bytes) -> tuple[list[Part], bool]:
    """(the parts in file order, whether the book has a contents that names them)."""
    starts = [0, *(m.end() for m in PAGE_BREAK.finditer(raw))]
    links = [(at, name) for at, name in _links(raw, starts) if at < len(raw)]
    cuts = set(starts)
    for at, _ in links:
        if raw[at:at + 1] == b"<" and at - max(c for c in cuts if c <= at) > _NEAR:
            cuts.add(at)
    order = sorted(cuts)
    parts = [Part(a, PAGE_BREAK.sub(b"", raw[a:b]), []) for a, b in zip(order, [*order[1:], len(raw)])]
    for place, (at, name) in enumerate(links):
        i = bisect_right(order, at) - 1
        if at - order[i] <= _NEAR:
            parts[i].names.append((place, name))
    return parts, bool(links)
