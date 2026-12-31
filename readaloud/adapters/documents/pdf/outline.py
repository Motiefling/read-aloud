"""A PDF's own outline as chapters: where in the text each entry begins."""

from __future__ import annotations

import re
import unicodedata
from typing import Container, Sequence

from ....core.ports.document import DocumentSection
from .model import Paragraph

_TOO_SHORT = 200            # characters: not worth a chapter
_WORD = re.compile(r"[^\W\d_]{3}")


def _plain(text: str) -> str:
    text = re.sub(r"^\s*(?:chapter\s+)?[\d.]*\s*", "", text.lower())
    return "".join(c for c in text if c.isalnum())


def _start(title: str, page: int, paras: Sequence[Paragraph]) -> int:
    """The paragraph that says the title on that page, or else the page's first one."""
    first = next((i for i, p in enumerate(paras) if p.page >= page), len(paras))
    wanted = _plain(title)
    for i in range(first, len(paras)):
        if paras[i].page > page:
            break
        said = _plain(paras[i].text)
        if len(said) >= 4 and (said.startswith(wanted) or (len(said) <= 90 and wanted.startswith(said))):
            return i
    return first


def whole(paras: Sequence[Paragraph], pages: Container[int] | None = None, title: str | None = None) -> DocumentSection:
    """``pages``: only what begins on these, from 1."""
    return DocumentSection(tuple(p.text for p in paras if pages is None or p.page + 1 in pages), title)


def chapters(toc: Sequence[Sequence], paras: Sequence[Paragraph], enough: int, pages: Container[int] | None = None) -> list[DocumentSection]:
    """Goes down the outline until a chapter is no longer than ``enough`` characters on average. One section if the
    outline is no help: some only list the page numbers or the files the PDF was made from."""
    named = [(level, " ".join(unicodedata.normalize("NFKC", title).split()), page - 1)
             for level, title, page in toc if page > 0 and _WORD.search(title)]
    size = sum(len(p.text) for p in paras)
    starts: dict[int, str] = {}
    for depth in sorted({level for level, _, _ in named}):
        found: dict[int, str] = {}
        for level, title, page in named:
            if level <= depth and (at := _start(title, page, paras)) < len(paras):
                found[at] = title                       # "Part I" and its first chapter: the chapter's name
        if len(found) >= 3:
            starts = found
            if size / len(found) <= enough:
                break
    if not starts:
        return [whole(paras, pages)]
    # A page that only says "Part II" opens the chapter after it.
    cuts = [0]
    for at in sorted(starts):
        if at and sum(len(p.text) for p in paras[cuts[-1]:at]) < _TOO_SHORT:
            starts[cuts[-1]] = starts[at]
        elif at:
            cuts.append(at)
    return [s for a, b in zip(cuts, [*cuts[1:], len(paras)]) if (s := whole(paras[a:b], pages, starts.get(a))).paragraphs]
