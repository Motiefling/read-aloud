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
    assert [b.text for b in outcome.doc.speech.blocks] == ["The word jen means humaneness, says Jose.", "Dr. Win agreed."]
    assert [(r.stage.value, r.state.value) for r in records] == [("translate", "skipped"), ("speech_prep", "done"), ("validate", "done")]
    assert records[-1].detail["characters_not_spoken"] == 2
    shown, _ = read_along(outcome.doc, [], None)
    assert " ".join(s.text for s in shown[1].sentences) == "Dr. Win agreed." or shown[1].sentences[-1].text == "Nguyen agreed."


def test_a_word_fix_cant_put_chinese_into_the_narration():
    outcome, records = gate_source(Files(), SectionDoc("w", "s", TextLayer("en", blocks=(Block("s0001.b0001", "A lamp."),))), [("lamp", "灯")], "now")
    assert not outcome.passed and records[-1].state.value == "failed"
