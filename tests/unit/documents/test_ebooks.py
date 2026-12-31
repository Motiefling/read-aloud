"""The EPUB and MOBI readers, on books made up here."""

import pytest

from readaloud.adapters.documents.epub import EpubReader
from readaloud.adapters.documents.html_text import paragraphs_of
from readaloud.adapters.documents.mobi import MobiReader, unpack
from readaloud.adapters.documents.registry import document_readers
from readaloud.core.ports.document import DocumentError

from .made_up_books import PNG, epub, mobi, novel


def titles(doc):
    return [s.title for s in doc.sections]


def test_each_file_has_one_reader_whatever_its_name():
    for data, id in ((novel(), "epub"), (mobi(b"<p>Hello there.</p>"), "mobi")):
        assert [r.id for r in document_readers() if r.recognizes(data)] == [id]
    for data in (b"", b"PK\x03\x04 a zip, but no book", b"plain text"):
        assert not any(r.recognizes(data) for r in document_readers())


def test_an_epub_says_what_it_is():
    doc = EpubReader().read(novel())
    assert (doc.title, doc.author, doc.language, doc.cover) == ("The Lantern", "A. Writer", "en", PNG)
    assert titles(doc) == ["Chapter 1", "Chapter 2", "Chapter 3"]
    assert doc.sections[0].paragraphs == ("Chapter 1", "It was a quiet evening, and the lantern burned low.", "Chapter 1 ends here.")


def test_a_chapter_split_over_pages_is_one_chapter():
    doc = EpubReader().read(epub({"a.xhtml": "<p>One.</p>", "a_split.xhtml": "<p>Still one.</p>", "b 2.xhtml": "<p>Two.</p>"},
                                 [("First", "a.xhtml", ()), ("Second", "b%202.xhtml", ())]))
    assert [(s.title, s.paragraphs) for s in doc.sections] == [("First", ("First", "One.", "Still one.")), ("Second", ("Second", "Two."))]


def test_many_chapters_on_one_page_are_cut_where_the_contents_says():
    body = '<h2 id="x1">First</h2><p>One.</p><p><a id="x2"/>Second begins.</p><h3 id="deep">Deep</h3><p>Two.</p>'
    doc = EpubReader().read(epub({"all.xhtml": body}, [("First", "all.xhtml#x1", ()), ("Second", "all.xhtml#x2", [
        ("Sub", "all.xhtml#x2", [("Deep", "all.xhtml#deep", ())])])]))
    assert [(s.title, s.paragraphs) for s in doc.sections] == [
        ("First", ("First", "One.")), ("Second", ("Second begins.", "Deep", "Two."))]


def test_the_new_contents_is_read_without_its_page_list():
    nav = ('<html xmlns="http://www.w3.org/1999/xhtml" xmlns:epub="http://www.idpf.org/2007/ops"><body>'
           '<nav epub:type="page-list"><ol><li><a href="a.xhtml#p1">1</a></li><li><a href="a.xhtml#p2">2</a></li></ol></nav>'
           '<nav epub:type="toc"><ol><li><a href="a.xhtml">Dawn</a></li><li><a href="b.xhtml">Dusk</a></li></ol></nav></body></html>')
    doc = EpubReader().read(epub({"a.xhtml": '<p id="p1">One.</p><p id="p2">More.</p>', "b.xhtml": "<p>Two.</p>"}, nav=nav))
    assert titles(doc) == ["Dawn", "Dusk"]


def test_without_a_contents_each_page_is_a_chapter_named_by_how_it_opens():
    doc = EpubReader().read(epub({"a.xhtml": "<h1>Chapter One</h1><h2>The Lamp</h2><p>Text.</p>", "b.xhtml": "<p>THE GLASS FLOOR</p><p>Text.</p>",
                                  "c.xhtml": "<p>He left. It rained.</p><p>Text.</p>"}))
    assert titles(doc) == ["Chapter One: The Lamp", "THE GLASS FLOOR", None]


def test_books_that_cant_be_read_say_why():
    locked = ('<encryption xmlns:e="http://www.w3.org/2001/04/xmlenc#"><e:CipherReference URI="OPS/a.xhtml"/></encryption>')
    fonts = locked.replace("a.xhtml", "font.otf")
    with pytest.raises(DocumentError, match="copy-protected"):
        EpubReader().read(epub({"a.xhtml": "<p>x</p>"}, extra={"META-INF/encryption.xml": locked}))
    assert EpubReader().read(epub({"a.xhtml": "<p>x</p>"}, extra={"META-INF/encryption.xml": fonts})).sections
    with pytest.raises(DocumentError, match="damaged"):
        EpubReader().read(novel()[:300])
    for kwargs, why in (({"protected": 2}, "copy-protected"), ({"version": 8}, "KF8"), ({"compression": 17480}, "Calibre"), ({"compression": 9}, "unknown")):
        with pytest.raises(DocumentError, match=why):
            MobiReader().read(mobi(b"<p>x</p>", **kwargs))
    with pytest.raises(DocumentError, match="damaged"):
        MobiReader().read(mobi(b"<p>x</p>")[:90])


def test_a_mobi_cut_in_the_middle_of_characters_reads_whole():
    html = "<h1>1</h1><p>" + "é“”" * 40 + "</p><mbp:pagebreak/><p>Prologue</p><p>The end came “early”.</p>"
    for extras in ({}, {"flags": 2, "trailer": b"zz\x83"}):
        doc = MobiReader().read(mobi(html.encode(), **extras))
        assert (doc.title, doc.author) == ("The Lantern", "A. Writer")
        assert [(s.title, s.paragraphs) for s in doc.sections] == [
            ("1", ("1", "é“”" * 40)), ("Prologue", ("Prologue", "The end came “early”."))]


def test_unpacking():
    assert unpack(b"abc" + bytes([0x80 | 0, 0x18 | 2]) + b"\x02\xff\xfe" + b"\xe8") == b"abc" + b"abcab" + b"\xff\xfe" + b" h"


def test_what_is_read_from_html():
    p = paragraphs_of("<style>x{}</style><h1>A<br/>B</h1><p>Rea\u00adson.<sup><a href='#n'>14</a></sup> The 2<sup>nd</sup> of 10<sup>6</sup>"
                      "</p><script>no()</script><div>.........</div><p>unclosed &amp; fine")
    assert p.texts == ["A", "B", "Reason. The 2nd of 106", "…", "unclosed & fine"]
    assert p.headings == [True, True, False, False, False]
