"""Which pages of a book are the publisher's, not the author's: contents, copyright, praise, lists of other books. They
are for the eye, so they aren't narrated. The file itself is kept (``apps/server/uploads.py``), so nothing is lost.

Careful on purpose: a page has to say what it is. What only looks like a blurb stays in."""

from __future__ import annotations

import re

_CONTENTS = re.compile(r"(?:table of )?contents(?: page)?", re.IGNORECASE)
_NAMED = re.compile(r"(?:(?:advance |critical )?(?:praise|acclaim|raves)(?: for\b.*)?|copyright(?: page| notice)?|publisher[’']?s note"
                    r"|(?:also|other (?:books|titles|works|novels)|(?:books|titles|works|novels)(?: written)?) by\b.*"
                    r"|by the same author)", re.IGNORECASE)
_SURELY_LEGAL = re.compile(r"\bISBN\b|all rights reserved|library of congress", re.IGNORECASE)
_LEGAL = [re.compile(p, re.IGNORECASE) for p in (
    r"\bISBN\b", r"all rights reserved", r"library of congress", r"(?:©|\(c\)|copyright)\s*(?:©|\(c\))?\s*(?:by\b|\d{4})",
    r"(?:first|previously) published|published by", r"no part of this (?:book|publication)|without (?:the )?(?:prior )?(?:written )?permission",
    r"work of fiction")]
_LONGEST_NAMED = 20_000        # characters: a chapter called "Praise" is longer than a page of praise
_LONGEST_LEGAL = 8_000
_LIST_LINE = 60                # characters a line, on average: a list, not sentences


def _is_list(paragraphs: list[str] | tuple[str, ...], line: int = _LIST_LINE) -> bool:
    return sum(map(len, paragraphs)) < line * len(paragraphs)


def is_publishers_page(title: str | None, paragraphs: list[str] | tuple[str, ...]) -> bool:
    size = sum(map(len, paragraphs))
    names = [" ".join(n.split()).strip(" .:") for n in (title or "", *paragraphs[:1])]
    if any(_CONTENTS.fullmatch(n) for n in names):
        return len(paragraphs) < 3 or _is_list(paragraphs, 100)
    if size <= _LONGEST_NAMED and any(_NAMED.fullmatch(n) for n in names):
        return True
    text = "\n".join(paragraphs) if size <= _LONGEST_LEGAL else ""
    enough = 2 if size > 1000 else 1
    return bool(_SURELY_LEGAL.search(text)) and sum(bool(p.search(text)) for p in _LEGAL) >= enough


def authors_pages(pages: list[tuple[str | None, list[str]]]) -> list[bool]:
    """For each page of a book, in order: whether it belongs to the text. Behind the first publisher's page at the end,
    pages that are only lists go too (praise in single lines, more books to buy)."""
    publishers = [is_publishers_page(title, texts) for title, texts in pages]
    ending = len(pages)
    while ending and (publishers[ending - 1] or sum(map(len, pages[ending - 1][1])) < _LONGEST_LEGAL // 2):
        ending -= 1
    first = next((i for i in range(ending or len(pages), len(pages)) if publishers[i]), len(pages))
    return [not (p or (i > first and _is_list(texts))) for i, (p, (_, texts)) in enumerate(zip(publishers, pages))]
