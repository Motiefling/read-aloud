"""Correcting a chapter's text: what was there before is never lost."""

from dataclasses import replace

import pytest

from readaloud.base.models import Block, SectionDoc, TextLayer
from readaloud.core.edits import Change, EditConflict, EditRefused, corrected, keep, paragraphs


def _layer(lang, *texts):
    return TextLayer(lang=lang, blocks=tuple(Block(f"s1.b{i}", t) for i, t in enumerate(texts, 1)))


ENGLISH = SectionDoc("w", "s", _layer("en", "The lamp was lit.", "Page 12", "It burned  all\nnight."),
                     speech=_layer("en", "The lamp was lit.\n", "Page 12\n", "It burned all night.\n"))
CHINESE = SectionDoc("w", "s", _layer("zh", "燈亮了。", "燈滅了。"), _layer("en", "The lamp was lid.", "The lamp went out."))


def _edit(doc, *changes):
    return corrected(doc, [Change(*c) for c in changes], by="port", at="now")


def test_an_english_book_is_corrected_in_its_own_text_and_can_be_put_back():
    doc, changed = _edit(ENGLISH, ("s1.b1", "The lamp was lit.", " The lantern\nwas lit. "), ("s1.b2", "Page 12", ""))
    assert changed == ["s1.b1", "s1.b2"]
    assert [b.text for b in doc.source.blocks] == ["The lantern was lit.", "", "It burned  all\nnight."]
    again, _ = _edit(doc, ("s1.b1", "The lantern was lit.", "The torch was lit."))
    shown = paragraphs(again)
    assert [(p.text, p.original) for p in shown] == [
        ("The torch was lit.", "The lamp was lit."), ("", "Page 12"), ("It burned  all\nnight.", None)]
    back, _ = _edit(again, ("s1.b1", "The torch was lit.", "The lamp was lit."), ("s1.b2", "", "Page 12"))
    assert back.source == ENGLISH.source and back.meta["edits"] == {}


def test_a_translation_is_corrected_and_the_source_stays():
    doc, _ = _edit(CHINESE, ("s1.b1", "The lamp was lid.", "The lamp was lit."))
    assert doc.source == CHINESE.source and doc.translation.blocks[0].text == "The lamp was lit."


def test_what_looks_the_same_is_no_change():
    assert _edit(ENGLISH, ("s1.b3", "It burned all night.", "It burned all night.")) == (ENGLISH, [])


def test_text_of_the_old_app_is_corrected_line_by_line():
    old = SectionDoc("w", "s", _layer("zh", "燈亮了。"), TextLayer("en", "none", text="One.\n\nTwo.\nThree."))
    assert [(p.block_id, p.text) for p in paragraphs(old)] == [("line.1", "One."), ("line.3", "Two."), ("line.4", "Three.")]
    doc, _ = _edit(old, ("line.3", "Two.", "Two and a half."))
    assert doc.translation.text == "One.\n\nTwo and a half.\nThree."


@pytest.mark.parametrize("doc, change, error, words", [
    (ENGLISH, ("s1.b1", "Something else.", "x"), EditConflict, "Somebody else"),
    (ENGLISH, ("s9.b9", "", "x"), EditConflict, "Somebody else"),
    (CHINESE, ("s1.b1", "The lamp was lid.", " "), EditRefused, "left empty"),
])
def test_what_is_refused(doc, change, error, words):
    with pytest.raises(error, match=words):
        _edit(doc, change)


def test_a_chapter_with_nothing_left_is_refused():
    with pytest.raises(EditRefused, match="nothing left"):
        _edit(ENGLISH, *[(b.id, b.text, "") for b in ENGLISH.source.blocks])


def test_a_new_translation_keeps_the_corrected_paragraphs():
    doc, _ = _edit(CHINESE, ("s1.b1", "The lamp was lid.", "The lamp was lit."))
    layer, meta = keep(doc, _layer("en", "A lamp shone.", "A lamp went out."))
    assert [b.text for b in layer.blocks] == ["The lamp was lit.", "A lamp went out."]
    assert meta["edits"]["s1.b1"]["was"] == "A lamp shone."
    assert keep(CHINESE, layer) == (layer, CHINESE.meta)


def test_a_corrected_paragraph_that_is_left_out_is_set_aside_until_it_is_back():
    doc, _ = _edit(CHINESE, ("s1.b1", "The lamp was lid.", "The lamp was lit."), ("s1.b2", CHINESE.translation.blocks[1].text, "Thanks, everybody."))
    layer, meta = keep(doc, _layer("en", "A lamp shone.", ""), {"s1.b2"})
    assert [b.text for b in layer.blocks] == ["The lamp was lit.", ""] and list(meta["edits"]) == ["s1.b1"]
    without = replace(doc, translation=layer, meta=meta)
    assert [p.block_id for p in paragraphs(without)] == ["s1.b1"]
    again, meta = keep(without, _layer("en", "A lamp shone.", ""), {"s1.b2"})          # and once more
    layer, meta = keep(replace(without, translation=again, meta=meta), _layer("en", "A lamp shone.", "Thank you all."))
    assert [b.text for b in layer.blocks] == ["The lamp was lit.", "Thanks, everybody."] and "edits_left_out" not in meta
    assert meta["edits"]["s1.b2"]["was"] == "Thank you all."
