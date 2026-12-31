"""The PDF reader, on papers drawn here. The real check is on Port's own papers, which can't be in the repository
(DESIGN_LOG D32)."""

import importlib.util

import pytest

pymupdf = pytest.importorskip("pymupdf")

from readaloud.adapters.documents import registry                                  # noqa: E402
from readaloud.adapters.documents.pdf.model import Paragraph                       # noqa: E402
from readaloud.adapters.documents.pdf.outline import chapters                      # noqa: E402
from readaloud.adapters.documents.pdf.reader import PdfReader                      # noqa: E402
from readaloud.adapters.documents.pdf.words import join, plain_letters             # noqa: E402
from readaloud.base.config import PdfSettings                                      # noqa: E402
from readaloud.core.ports.document import DocumentError                            # noqa: E402

from .made_up_pdfs import column, paper, put                                       # noqa: E402


def read(data, chapter_chars=60_000):
    return PdfReader(PdfSettings(), chapter_chars).read(data)


def text_of(doc):
    return "\n".join(p for s in doc.sections for p in s.paragraphs)


def test_only_the_text_of_a_paper_is_read_in_column_order():
    doc = read(paper())
    text = text_of(doc)
    assert (doc.title, doc.author, len(doc.sections)) == ("On Keeping Lanterns", "A. Writer", 1)
    assert "Journal of Made-Up" not in text and "footnote nobody" not in text
    assert "This claim has a note" in text and "note14" not in text and "note 14" not in text
    assert not any(line.strip().isdigit() for line in text.split("\n"))
    places = [text.index(f"Column {c} of page {n} begins") for n in range(1, 5) for c in (1, 2)]
    assert places == sorted(places)
    assert text.count("The keeper of the lantern had walked along the harbour wall every evening") == 24


def test_reading_stops_at_the_references():
    def last(page):
        put(page, 70, 640, "References", 12, "hebo")
        column(page, 70, 660, 400, "Writer, A. (1999). A book that is only listed.")
    text = text_of(read(paper(cols=1, last=last)))
    assert "only listed" not in text and "page 4 begins" in text


def test_a_long_book_is_cut_by_its_outline_as_deep_as_needed():
    outline = [[1, "Part I", 1], [2, "Column 1 of page 1", 1], [2, "Column 1 of page 3", 3], [1, "Part II", 5], [2, "Column 1 of page 6", 6]]
    data = paper(pages=8, cols=1, outline=outline)
    assert len(read(data).sections) == 1                                     # short enough to stay whole
    found = read(data, chapter_chars=5000).sections
    assert [s.title for s in found] == ["Column 1 of page 1", "Column 1 of page 3", "Part II", "Column 1 of page 6"]
    assert found[1].paragraphs[0].startswith("Column 1 of page 3 begins")
    assert text_of(read(data, chapter_chars=5000)) == text_of(read(data))


def test_outlines_that_say_nothing_are_not_used():
    paras = [Paragraph("Word " * 60, "body", n) for n in range(9)]
    pages = [[1, str(200 + n), n + 1] for n in range(9)]
    assert [s.title for s in chapters(pages, paras, 100)] == [None]
    assert [s.title for s in chapters([[1, "Only one", 1]], paras, 100)] == [None]


def test_an_almost_empty_part_opens_the_next_chapter():
    paras = [Paragraph("Part One", "heading", 0), Paragraph("Dawn", "heading", 1), Paragraph("a" * 300, "body", 1),
             Paragraph("Dusk", "heading", 2), Paragraph("b" * 300, "body", 2)]
    found = chapters([[1, "Part One", 1], [1, "1. Dawn", 2], [1, "2. Dusk", 3]], paras, 100)
    assert [(s.title, s.paragraphs[0]) for s in found] == [("1. Dawn", "Part One"), ("2. Dusk", "Dusk")]


def test_pdfs_that_cant_be_read_say_why():
    blank = pymupdf.open()
    blank.new_page().draw_rect((100, 100, 300, 300))
    german = pymupdf.open()
    column(german.new_page(), 70, 90, 400, "Der Hafen lag still und niemand sprach ein Wort über das Licht. " * 20)
    for data, why in ((blank.tobytes(), "scan"), (paper(password="x"), "password"), (german.tobytes(), "doesn’t read as English"),
                      (b"%PDF-1.7 and then nothing", "damaged|scan")):
        with pytest.raises(DocumentError, match=why):
            read(data)


@pytest.mark.parametrize("title, author, kept", [
    ("Microsoft Word - final.doc", "mcdonaldm", (None, None)), ("someTitle", "", (None, None)), ("", None, (None, None)),
    ("The  Ethics of Lamps", "Ann Lee", ("The Ethics of Lamps", "Ann Lee"))])
def test_titles_that_programs_made_up_are_not_used(title, author, kept):
    doc = read(paper(pages=2, title=title, author=author))
    assert (doc.title, doc.author) == kept


@pytest.mark.parametrize("a, b, whole", [
    ("the univer-", "salizable rule", "the universalizable rule"), ("a self-", "sufficient town", "a self-sufficient town"),
    ("of proba-", "bility", "of probability"), ("the VC-", "dimension", "the VC-dimension"), ("one", "two", "one two"),
    ("他走进了", "房间。", "他走进了房间。")])
def test_lines_are_joined_as_they_were_written(a, b, whole):
    assert join(a, b) == whole


def test_letters():
    assert plain_letters("The beneﬁ t can aﬀ ect staﬀ members, eﬃcient\u00ad ly: 𝑥² … di↵er") == \
        "The benefit can affect staff members, efficient ly: x² … differ"


def test_without_the_library_the_other_kinds_still_work(monkeypatch, caplog):
    assert [r.id for r in registry.document_readers()] == ["epub", "pdf", "mobi"]
    assert [r.id for r in registry.document_readers() if r.recognizes(paper(pages=2))] == ["pdf"]
    real = importlib.util.find_spec
    monkeypatch.setattr(importlib.util, "find_spec", lambda name, *a: None if name == "pymupdf" else real(name, *a))
    assert [r.id for r in registry.document_readers()] == ["epub", "mobi"] and "PyMuPDF isn't installed" in caplog.text
