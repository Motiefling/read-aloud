"""Rules for uploaded files (core/uploads.py) and preparing text that needs no translation."""

import pytest

from readaloud.base.models import Block, SectionDoc, TextLayer
from readaloud.core.ports.document import Document, DocumentError, DocumentSection
from readaloud.core.read_along import read_along
from readaloud.core.stages.validate import gate_source
from readaloud.core.uploads import chapters_of, identities, language_of, title_of

BOTH = ("en", "zh")


def doc(*paragraphs, **about):
    return Document(sections=(DocumentSection(tuple(paragraphs), about.pop("name", None)),), **about)


@pytest.mark.parametrize("text, said, lang", [
    ("The word 仁 (ren) is hard to translate, says the paper.", None, "en"),
    ("The usual text.", "en-US", "en"), ("The usual text.", "zh", "en"), ("The usual text.", "und", "en"),
    ("他走进了房间，看见了那盏灯。", "en", "zh"), ("他走进了房间，看见了那盏灯。", None, "zh")])
def test_language(text, said, lang):
    assert language_of(doc(text, language=said), BOTH) == lang


@pytest.mark.parametrize("text, said, name", [("Il pleut.", "fr-FR", "French"), ("彼は部屋に入った。それを見た。", "ja", "Japanese"), ("Es regnet.", "ger", "German")])
def test_other_languages_are_refused_by_name(text, said, name):
    with pytest.raises(DocumentError, match=f"in {name}. Only books in English or Chinese"):
        language_of(doc(text, language=said), BOTH)


def test_long_chapters_are_cut_evenly_between_paragraphs_and_nothing_is_lost():
    paragraphs = [f"Paragraph {i} " + "x" * 90 for i in range(66)]
    parts = chapters_of(doc(*paragraphs, name="Long"), 3000)
    assert [p.title for p in parts] == ["Long, part 1", "Long, part 2", "Long, part 3"]
    assert [q for p in parts for q in p.paragraphs] == paragraphs
    sizes = [sum(map(len, p.paragraphs)) for p in parts]
    assert max(sizes) - min(sizes) < 300 and max(sizes) <= 3000


def test_sections_without_words_are_left_out():
    d = Document(sections=(DocumentSection(("* * *",)), DocumentSection((" Text \n here ", "——"), "T")))
    assert chapters_of(d, 100) == [DocumentSection(("Text here",), "T")]
    with pytest.raises(DocumentError, match="No text"):
        chapters_of(doc("* * *"), 100)


def _book(*sections):
    return Document(sections=tuple(DocumentSection(tuple(ps), title) for title, *ps in sections))


def test_a_page_with_a_few_words_opens_the_next_chapter():
    long = "x" * 3000
    found = chapters_of(_book((None, "For A."), ("One", "One", long), ("Two", "Two", long), (None, "The end.")), 9000)
    assert [(c.title, c.paragraphs) for c in found] == [("One", ("For A.", "One", long)), ("Two", ("Two", long, "The end."))]
    short = chapters_of(_book(("One", "Go."), ("Two", "Stop.")), 9000)                    # all of them short: a book of small poems
    assert [c.title for c in short] == ["One", "Two"]


def test_a_long_opening_before_real_chapters_keeps_their_titles():
    found = chapters_of(_book((None, "x" * 900), ("One", "y" * 300), ("Two", "z" * 300)), 500)
    assert [c.title for c in found][-2:] == ["One", "Two"]


def test_a_better_reader_makes_a_new_book_of_the_same_file():
    assert identities("f", "a", "epub", "1") == identities("f", "a")
    assert len({identities("f", "a")[0], identities("f", "a", "epub", "2")[0], identities("f", "a", "pdf", "2")[0]}) == 3


def test_titles():
    assert title_of(doc("x", title=" A Book "), "f.epub") == "A Book"
    assert title_of(doc("x"), "C:\\books\\My_Paper 2020.v2.pdf") == "My Paper 2020.v2"
    assert title_of(doc("x"), "") == "Untitled book"


def test_two_people_get_different_second_names_that_dont_name_them():
    a, b = identities("sha256:f", "a@example.com"), identities("sha256:f", "b@example.com")
    assert a[0] == b[0] == "sha256:f" and a[1] != b[1] and "example" not in a[1]


class Files:
    def write_doc(self, doc):
        self.doc = doc

    def doc_key(self, work_id, section_id):
        return "k"


def test_text_that_needs_no_translation_is_prepared_and_shown_as_written():
    source = [Block("s0001.b0001", "The word jen 仁 (仁) means humaneness, says José."), Block("s0001.b0002", "Dr. Nguyen agreed.")]
    outcome, records = gate_source(Files(), SectionDoc("w", "s", TextLayer("en", blocks=tuple(source))), [("Nguyen", "Win")], "now")
    assert outcome.passed
    assert [b.text for b in outcome.doc.speech.blocks] == ["The word jen means humaneness, says Jose.\n", "Dr. Win agreed.\n"]
    assert [(r.stage.value, r.state.value) for r in records] == [("translate", "skipped"), ("speech_prep", "done"), ("validate", "done")]
    assert records[-1].detail["characters_not_spoken"] == 2
    shown, _ = read_along(outcome.doc, [], None)
    assert [[s.text for s in p.sentences] for p in shown] == [[source[0].text], [source[1].text]]


def test_a_word_fix_cant_put_chinese_into_the_narration():
    outcome, records = gate_source(Files(), SectionDoc("w", "s", TextLayer("en", blocks=(Block("s0001.b0001", "A lamp."),))), [("lamp", "灯")], "now")
    assert not outcome.passed and records[-1].state.value == "failed"
