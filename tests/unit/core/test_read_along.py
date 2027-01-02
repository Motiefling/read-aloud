"""Read-along: the text shown, matched to the times of the narration, whatever happened since."""

import pytest

from readaloud.base.models import Block, Render, ReplacementRule, SectionDoc, StageRecord, TextLayer, VoicePreset
from readaloud.core.queue.inputs import render_input
from readaloud.core.read_along import is_of_this_text, read_along
from readaloud.core.stages import render as R
from readaloud.core.stages import speech_prep

TEXT = (("b1", 'The gate opened. "Who is there?" asked Nguyen. Nobody answered him.'), ("b2", "It rained."),
        ("b3", "Nguyen waited, and then he waited some more, because the road was long and he had time. He sat."))
SAY = [("Nguyen", "Win")]


def _layer(lines):
    return TextLayer(lang="en", blocks=tuple(Block(b, t) for b, t in lines))


def _doc(lines=TEXT, rules=()):
    return SectionDoc("w", "s", TextLayer("zh"), _layer(lines), _layer(speech_prep.prepare(list(lines), list(rules))[0]))


def _old_doc(lines=TEXT):
    return SectionDoc("w", "s", TextLayer("zh"), TextLayer("en", "none", text="\n\n".join(t for _, t in lines)))


def _narrate(doc, rules=(), cut=None):
    """What the worker writes: sentences as the server leases them, one second for every ten letters."""
    stored = [ReplacementRule(str(i), "speech_prep", a, b, "", "") for i, (a, b) in enumerate(rules)]
    sents = render_input(doc, stored, VoicePreset.single("x", "e"), "k").sentences
    if cut:
        sents = speech_prep.prepare([(b.id, b.text) for b in (doc.speech or doc.translation).blocks], [], cut=cut)[1]
    _, spans, total = R.layout([(s.block_id, s.index, len(s.text) / 10) for s in sents], sentence_gap_s=0.1, block_gap_s=0.5)
    return R.alignment_doc(work_id="w", section_id="s", audio_key="a", preset_hash="p", duration_s=total, spans=spans,
                           texts={s.index: s.text for s in sents})


def _words(paragraphs):
    return [[s.text for s in p.sentences] for p in paragraphs]


def test_each_sentence_gets_its_time():
    doc = _doc()
    align = _narrate(doc)
    paragraphs, timed = read_along(doc, [], align)
    assert timed and [p.block_id for p in paragraphs] == ["b1", "b2", "b3"]
    assert [(s.start_s, s.end_s) for p in paragraphs for s in p.sentences] == [
        (x["start_s"], x["end_s"]) for x in align["sentences"]]
    assert _words(paragraphs)[1] == ["It rained."]


def test_closing_quotes_are_kept():
    lines = (("b1", 'She said, "Go home." He did. "Now?" "Yes, now."'),)
    doc = _doc(lines)
    align = _narrate(doc)
    paragraphs, timed = read_along(doc, [], align)
    assert timed and _words(paragraphs) == [['She said, "Go home."', "He did.", '"Now?"', '"Yes, now."']]
    assert align["sentences"][0]["chars"] == len('She said, "Go home."')     # what the narrator got


@pytest.mark.parametrize("cut", [speech_prep.cut, speech_prep.cut_before_d60])
def test_narrations_from_before_the_sentences_were_cut_differently_keep_their_times(cut):
    doc = _doc((("b1", '"Stop!" she said. Mr. Lin stopped.'), ("b2", "It rained. So do I. He left.")))
    align = _narrate(doc, cut=cut)
    paragraphs, timed = read_along(doc, [], align)
    assert timed and [s.start_s for p in paragraphs for s in p.sentences] == [x["start_s"] for x in align["sentences"]]
    assert _words(paragraphs)[0] == (['"Stop!" she said.', "Mr. Lin stopped."] if cut is speech_prep.cut else ['"Stop!"', "she said.", "Mr.", "Lin stopped."])
    assert _words(paragraphs)[1] == ["It rained.", "So do I.", "He left."]


def test_the_translation_is_shown_not_how_it_is_pronounced():
    doc = _doc(rules=SAY)
    paragraphs, timed = read_along(doc, SAY, _narrate(doc))
    assert timed and "Nguyen" in str(_words(paragraphs)) and "Win " not in str(_words(paragraphs))


def test_a_paragraph_the_rules_split_differently_is_shown_as_narrated():
    rules = [("rained", "rained. Hard")]
    doc = _doc(rules=rules)
    paragraphs, timed = read_along(doc, rules, _narrate(doc))
    assert timed and _words(paragraphs)[1] == ["It rained.", "Hard."]


def test_a_long_sentence_cut_elsewhere_is_shown_as_narrated():
    text = "Nguyen " * 30 + "walked on, " + "and the road went over the hill, " * 9 + "Nguyen said."
    doc = _doc((("b1", text),), SAY)
    align = _narrate(doc)
    paragraphs, timed = read_along(doc, SAY, align)
    assert timed and len(align["sentences"]) == 2
    assert [len(s) for s in _words(paragraphs)[0]] == [s["chars"] for s in align["sentences"]]


def test_times_need_every_sentence_as_long_as_it_was():
    other = _doc((TEXT[0], ("b2", "It poured down."), TEXT[2]))
    assert read_along(other, [], _narrate(_doc()))[1] is False


def test_which_audio_belongs_to_the_text():
    now = StageRecord("s", "speech_prep", "done", "made-from", "c", "", output_hash="layer")
    for made_from, fits in (("layer", True), ("made-from", True), ("another", False)):
        assert is_of_this_text(Render("s", "p", made_from, "full", ""), now) is fits
    assert not is_of_this_text(Render("s", "p", "layer", "full", ""), None)


def test_old_text_narrated_again_keeps_its_lines_and_survives_a_later_rule():
    doc = _old_doc()
    align = _narrate(doc)
    paragraphs, timed = read_along(doc, SAY, align)      # the rule came after the narration
    assert timed and len(paragraphs) == 3 and {p.block_id for p in paragraphs} == {"s"}
    assert paragraphs[-1].sentences[-1].end_s == align["duration_s"]


def test_another_translation_or_no_times_leaves_the_text_alone():
    for lines in (TEXT[:2], tuple((b, t.replace("a", "aaa")) for b, t in TEXT)):
        paragraphs, timed = read_along(_doc(lines), [], _narrate(_doc()))
        assert not timed and _words(paragraphs) and paragraphs[0].sentences[0].start_s is None
    assert read_along(_doc(), [], None)[1] is False


def test_lines_without_words_are_left_out():
    paragraphs, timed = read_along(_doc((("b1", "One."), ("b2", ""), ("b3", "Two."))), [], None)
    assert [p.block_id for p in paragraphs] == ["b1", "b3"] and not timed


def test_the_title_said_first_moves_the_times_and_is_not_shown():
    doc = _doc()
    sents = render_input(doc, [ReplacementRule("1", "speech_prep", "Nguyen", "Win", "", "")], VoicePreset.single("x", "e"), "k",
                         "Chapter 5: Nguyen Waits. Again.").sentences
    assert [(s.block_id, s.index, s.text) for s in sents][:3] == [
        ("title", 0, "Chapter 5: Win Waits. Again."), ("b1", 1, "The gate opened."), ("b1", 2, "\"Who is there?\" asked Nguyen.")]
    _, spans, total = R.layout([(s.block_id, s.index, 1.0) for s in sents], sentence_gap_s=0, block_gap_s=0)
    align = R.alignment_doc(work_id="w", section_id="s", audio_key="a", preset_hash="p", duration_s=total, spans=spans,
                            texts={s.index: s.text for s in sents})
    shown, timed = read_along(doc, [], align)
    assert timed and [p.block_id for p in shown] == ["b1", "b2", "b3"] and shown[0].sentences[0].start_s == 1


def test_a_title_a_word_fix_made_unfit_is_not_said():
    doc = _doc()
    bad = [ReplacementRule("1", "speech_prep", "Lamp", "燈", "", "")]
    assert render_input(doc, bad, VoicePreset.single("x", "e"), "k", "Chapter 5: Lamp.").sentences[0].block_id == "b1"


@pytest.mark.parametrize("title", ["Zhang Yifeng vs. Mo Hongtu", "Mr. Mo and Dr. Shen", "Room No. 5", "The Lamp, Pt. 2", "St. Shen", "Who? Me!", "Wait... What?"])
def test_a_title_is_said_in_one_piece(title):
    """Cut after "vs.", the voice says something else."""
    sents = render_input(_doc(), [], VoicePreset.single("x", "e"), "k", f"Chapter 2017: {title}.").sentences
    assert [s.text for s in sents if s.block_id == "title"] == [f"Chapter 2017: {title}."]
