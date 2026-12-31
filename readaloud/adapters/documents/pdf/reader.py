"""PDF: glyphs placed on pages, turned back into text a person would read aloud.

What belongs to the printed page is left out: stamps in the margin, running heads, page numbers, footnotes, note
numbers, tables, figures, pull-quotes and the list of references. What the page broke is repaired: fragments out
of order, columns, words cut at a line's end, and paragraphs that go on over a page. Comes from Port's PDF Reader,
where each rule was made for a paper that needed it; the comments say which mistake it prevents.
"""

from __future__ import annotations

import re
import threading
from contextlib import contextmanager
from dataclasses import replace
from typing import Iterator

import pymupdf

from ....base.config import PdfSettings
from ....base.vocab import WorkKind
from ....core.ports.document import Document, DocumentError
from . import footnotes, furniture, outline, running_heads
from .display import mark_repeated_display
from .glyphs import page_dict
from .lines import page_lines
from .model import Line, Paragraph, body_size
from .paragraphs import blocks_are_paragraphs, build_paragraphs, cut_references, merge_across_pages
from .words import COMMON_WORDS, plain_letters

_one_at_a_time = threading.Lock()              # PyMuPDF doesn't work in several threads at once
SCAN = "This PDF is a scan: it holds pictures of its pages and no text. Scans can’t be read yet."
GIBBERISH = ("The text in this PDF doesn’t read as English. Either it is in another language, or its fonts don’t say "
             "which letters they show.")


def _chars_per_page(pages: list[list[Line]]) -> float:
    return sum(len(ln.text) for lines in pages for ln in lines) / max(1, len(pages))


def _reads_as_english(paras: list[Paragraph]) -> bool:
    """English is a third common words. A PDF whose fonts carry a broken map, where "the" comes out as "WKH", has
    next to none, and no cleaning makes that readable. Text in other scripts has too few such words to judge."""
    words = re.findall(r"[A-Za-z']{2,}", " ".join(p.text for p in paras[:400]))
    return len(words) < 80 or sum(w.lower() in COMMON_WORDS for w in words) / len(words) >= 0.08


def _clean(doc: pymupdf.Document, cfg: PdfSettings) -> list[Paragraph]:
    pages: list[list[Line]] = []
    heights: list[float] = []
    for number in range(doc.page_count):
        page = doc.load_page(number)
        heights.append(page.rect.height)
        pages.append(page_lines(page, page_dict(page), number))
    if _chars_per_page(pages) < cfg.min_chars_per_page:
        raise DocumentError(SCAN)

    # The order matters: each pass measures the page with what the ones before it left.
    for lines in pages:
        for ln in lines:
            if ln.margin and not ln.drop:
                ln.drop = "margin note"
    mark_repeated_display(pages)
    furniture.mark_boilerplate(pages, cfg)
    running_heads.mark_repeats(pages, heights, cfg)
    running_heads.mark_positional_repeats(pages, heights, cfg)
    running_heads.mark_fuzzy_repeats(pages, heights, cfg)
    furniture.mark_page_numbers(pages, heights, cfg)
    furniture.mark_margin_neighbours(pages, heights, cfg)
    body = body_size(pages)
    footnotes.mark_footnotes(doc, pages, heights, body, cfg)
    footnotes.merge_drop_caps(pages, body)

    use_blocks = blocks_are_paragraphs(pages)
    paras = [p for lines in pages for p in build_paragraphs(lines, body, use_blocks)]
    paras = [replace(p, text=plain_letters(p.text)) for p in cut_references(merge_across_pages(paras), cfg)]
    return [p for p in paras if p.text.strip()]


def _title(meta: dict) -> str | None:
    """What programs put there by themselves ("Microsoft Word - final.doc", "someTitle") is no title."""
    title = " ".join((meta.get("title") or "").split())
    made_up = " " not in title or "_" in title or re.search(r"^microsoft |^untitled|\.\w{2,5}$", title, re.IGNORECASE)
    return None if made_up else title


@contextmanager
def _opened(data: bytes) -> Iterator[pymupdf.Document]:
    with _one_at_a_time:
        try:
            doc = pymupdf.open(stream=data, filetype="pdf")
        except (RuntimeError, ValueError):
            raise DocumentError("This PDF is damaged and can’t be opened.") from None
        with doc:
            if doc.needs_pass:
                raise DocumentError("This PDF is protected with a password, so it can’t be read.")
            yield doc


class PdfReader:
    id = "pdf"
    version = "2"
    kind = WorkKind.UPLOAD_PDF
    extensions = (".pdf",)
    paged = True

    def __init__(self, cfg: PdfSettings, chapter_chars: int) -> None:
        self.cfg, self.chapter_chars = cfg, chapter_chars

    def recognizes(self, data: bytes) -> bool:
        return b"%PDF-" in data[:1024]

    def count_pages(self, data: bytes) -> int:
        with _opened(data) as doc:
            return doc.page_count

    def read(self, data: bytes) -> Document:
        return self.read_pages(data, None)

    def read_pages(self, data: bytes, pages: frozenset[int] | None) -> Document:
        """Every page is looked at either way: what repeats from page to page, and the size of the body text, can't
        be told from a few of them."""
        with _opened(data) as doc:
            paras = _clean(doc, self.cfg)
            meta, toc, count = doc.metadata or {}, doc.get_toc(), doc.page_count
        if not _reads_as_english(paras):
            raise DocumentError(GIBBERISH)
        author = " ".join((meta.get("author") or "").split())
        sections = [outline.whole(paras, pages)] if sum(len(p.text) for p in paras) <= self.chapter_chars \
            else outline.chapters(toc, paras, self.chapter_chars, pages)
        return Document(title=_title(meta), author=author if " " in author else None, sections=tuple(sections),
                        page_count=count)
