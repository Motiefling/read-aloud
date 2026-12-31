"""Text recognized on pictures of pages. The real check is on Port's scanned papers (DESIGN_LOG D41)."""

import threading

import pytest

pytest.importorskip("pymupdf")

from readaloud.adapters.documents.pdf import recognized                       # noqa: E402
from readaloud.adapters.documents.pdf.fragments import collect_frags        # noqa: E402
from readaloud.adapters.documents.pdf.model import Line                       # noqa: E402
from readaloud.adapters.documents.pdf.pictures import language_data           # noqa: E402
from readaloud.adapters.documents.pdf.reader import PdfReader                 # noqa: E402
from readaloud.adapters.documents.pdf.words import english_words              # noqa: E402
from readaloud.base.config import PdfSettings                                 # noqa: E402
from readaloud.core.ports.document import OnlyPictures                        # noqa: E402

from .made_up_pdfs import paper, scan                                         # noqa: E402


@pytest.mark.parametrize("read, mended", [
    ("ofthe", "of the"), ("ofMachinery", "of Machinery"), ("anda", "and a"), ("asa", "as a"), ("often", "often"), ("offer", "offer"),
    ("into", "into"), ("idea", "idea"), ("ofqzx", "ofqzx")])
def test_glued_words(read, mended):
    assert recognized._apart(read, english_words()) == mended


def _lines(*texts):
    return [Line(text=t, x0=70, y0=100 + 12 * i, x1=400, y1=110 + 12 * i, size=10, bold=False, page=0, block=0) for i, t in enumerate(texts)]


def test_what_is_seen_in_a_drawing_goes_and_an_odd_line_in_prose_stays():
    lines = _lines("The keeper walked to the lantern and lit it again.", "(see fig. 2).", "The light fell on the wall beside the door.",
                   "Xf a3 VSvA |", "ee— RA Dh", "7 oak st ee | OC 5", "Then the evening was quiet and the lane was dark.")
    recognized.mend([lines])
    assert [ln.drop for ln in lines] == [None, None, None, *[recognized.NOISE] * 3, None]


def test_a_narrow_number_is_not_taken_for_a_note_number():
    spans = [{"text": t, "size": s, "flags": 12, "font": "GlyphLessFont"} for t, s in
             [("There", 9.7), (" ", 9.9), ("were", 9.9), (" ", 6.6), ("1", 6.6), (" ", 8.9), ("lanterns", 8.9)]]
    page = {"blocks": [{"type": 0, "lines": [{"dir": (1.0, 0.0), "bbox": (70, 142, 295, 151), "spans": spans}]}]}
    assert collect_frags(page)[0].text != "There were 1 lanterns"
    [frag] = collect_frags(recognized.even_sizes(page))
    assert frag.text == "There were 1 lanterns" and frag.size == 9.3


def test_a_scan_says_so_and_what_is_known_about_it():
    with pytest.raises(OnlyPictures) as e:
        PdfReader(PdfSettings(), 60_000).read(scan(paper(pages=2)))
    assert e.value.about.page_count == 2


@pytest.mark.skipif(language_data(PdfSettings()) is None, reason="no eng.traineddata here")
def test_reading_one_for_real():
    seen = []
    doc = PdfReader(PdfSettings(), 60_000).recognize(scan(paper(pages=2, cols=1)), frozenset({2}), lambda *p: seen.append(p), threading.Event())
    text = " ".join(p for s in doc.sections for p in s.paragraphs)
    assert "page 2 begins here" in text and "page 1 begins" not in text and seen == [(0, 1)]
