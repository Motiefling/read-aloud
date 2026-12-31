"""Books whose files are put together in ways a reader never notices: pages moved to the end, a novel without chapters."""

import re

from readaloud.adapters.documents.epub import EpubReader
from readaloud.adapters.documents.html_text import paragraphs_of
from readaloud.adapters.documents.mobi import MobiReader
from readaloud.core.book_matter import authors_pages, is_publishers_page
from readaloud.core.uploads import chapters_of

from .made_up_books import epub, mobi

LINE = "<p>The lamp burned low that evening, and nobody in the house spoke of it again.</p>"
LEGAL = "<p>First published in 1901</p><p>All rights reserved</p><p>ISBN 000</p>"
BLANK = '<div class="x">&nbsp;<br class="x"/></div>'


def _linked(parts, contents):
    """A MOBI text of ``parts`` with a contents page that links to them; ``contents``: (name, part number)."""
    pages = [p.encode() for p in parts]
    starts, at = [], len(b'<html><guide><reference type="toc" filepos=0000000000 /></guide>')
    for p in pages:
        starts.append(at)
        at += len(p) + len(b"<mbp:pagebreak/>")
    toc = b"<p>Contents</p>" + b"".join(b"<p><a filepos=%010d>%s</a></p>" % (starts[i], name.encode()) for name, i in contents)
    return b'<html><guide><reference type="toc" filepos=%010d /></guide>' % at + b"".join(p + b"<mbp:pagebreak/>" for p in pages) + toc


def test_a_mobi_is_read_in_the_order_of_its_contents_with_its_names():
    parts = ["<p>For A.</p>", "<p>PART ONE</p><p>The</p><p>Lamp</p>", "<p>1</p>" + LINE * 9, "<p>2</p>" + LINE * 9,
             "<p>Great!</p><p>Read it</p>", LEGAL, "<p>Here are some people who kept a lamp, and who never said a word about it to anybody.</p>"]
    names = [("Dedication", 0), ("PART ONE The Lamp", 1), ("1", 2), ("2", 3), ("Praise", 4), ("Copyright", 5)]
    doc = MobiReader().read(mobi(_linked(parts, names)))
    assert [s.title for s in doc.sections] == [None, "Dedication", "PART ONE The Lamp", "1", "2"]
    assert doc.sections[0].paragraphs == ("Here are some people who kept a lamp, and who never said a word about it to anybody.",)        # not in the contents: kept
    assert doc.sections[2].paragraphs == ("PART ONE", "The", "Lamp")


def test_a_mobi_is_cut_where_its_contents_points():
    text = "<p>I</p>" + LINE * 40 + "<p>II</p>" + LINE * 40 + "<p>III</p>" + LINE * 40
    head = b'<html><guide><reference type="toc" filepos=%010d /></guide>'
    size = len(head % 0)
    starts = [size + m.start() for m in re.finditer("<p>I+</p>", text)]
    toc = "<mbp:pagebreak/><p>Contents</p>" + "".join(f"<a filepos={at:010d}>{n}</a> " for at, n in zip(starts, ("One", "Two", "Three")))
    raw = head % (size + len(text) + 20) + text.encode() + toc.encode()
    doc = MobiReader().read(mobi(raw))
    assert [(s.title, len(s.paragraphs)) for s in doc.sections] == [("One", 41), ("Two", 41), ("Three", 41)]


def _scene(name, lines):
    return f"<p>{name} begins.</p>" + LINE * lines


def test_a_novel_without_chapters_is_cut_at_scene_breaks():
    pages = {"d.xhtml": "<p>For A.</p>", "a.xhtml": BLANK.join(_scene(f"Scene {i}", 20) for i in range(8)),
             "b.xhtml": "<h1>DO YOU SEE THE LAMP?</h1>" + LINE * 7 + BLANK + BLANK.join(_scene(f"Scene {i}", 20) for i in range(8, 16)),
             "w.xhtml": "<p>WORKS BY A. WRITER</p>" + "<p>The Lamp</p>" * 9, "p.xhtml": "<p>EVERYONE LOVES</p>" + "<p>A. Writer!</p>" * 9,
             "c.xhtml": LEGAL, "t.xhtml": "<p>Table of Contents</p><p>Title Page</p>"}
    doc = EpubReader().read(epub(pages, [("DO YOU SEE THE LAMP?", "b.xhtml", ())] * 2))
    parts = chapters_of(doc, 6000)
    assert [p.title for p in parts] == [f"Part {i}" for i in range(1, len(parts) + 1)] and len(parts) == 5
    assert all(p.paragraphs[0].endswith("begins.") for p in parts[1:])
    words = [q for p in parts for q in p.paragraphs]
    assert words[0] == "For A." and "DO YOU SEE THE LAMP?" in words and "* * *" not in words
    assert not {"WORKS BY A. WRITER", "A. Writer!", "ISBN 000", "Title Page"} & set(words)


def test_a_line_left_empty_is_a_scene_break():
    assert paragraphs_of(f"<h1>T</h1>{BLANK}<p>A</p>{BLANK}{BLANK}<p>B<br/>C</p><hr/><p>D</p>{BLANK}").texts == [
        "T", "A", "* * *", "B", "C", "* * *", "D"]


def test_only_pages_that_say_what_they_are_are_left_out():
    story = ["The old man sat down and looked at the lamp for a long time."] * 9
    assert not is_publishers_page("Praise be", story) and not is_publishers_page("Contents of a Drawer", story)
    assert not is_publishers_page(None, ["He wrote: all rights reserved.", *story * 20])
    assert is_publishers_page("Also by A. Writer", ["The Lamp"]) and is_publishers_page(None, ["CONTENTS", "One", "Two", "Three"])
    assert all(is_publishers_page(t, story) for t in ("Publisher's Note", "Copyright Page", "By the same author", "Critical praise for A."))
    assert authors_pages([("Contents", ["Contents", "One", "Two"]), ("One", ["One", "Yes."]), ("Two", ["Two", "No."])]) == [False, True, True]
