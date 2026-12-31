"""Uploaded books and papers: what is shown stays as written, what is said is what a person would say."""

import pytest

from readaloud.base.models import Block, SectionDoc, TextLayer, VoicePreset
from readaloud.core.queue.inputs import render_input
from readaloud.core.read_along import read_along
from readaloud.core.stages import as_written, speech_prep
from readaloud.core.stages import render as R
from readaloud.core.stages.validate import gate_source

PAPER = (("b1", "Trust is learned (Weaver, 1958, pp. 26, 33). It is lost quickly [3, 5–7]. Tanner et al. (2011) disagree."),
         ("b2", "(Weaver, 1958; Tanner & Holt 2004)"),
         ("b3", "See e.g. the work of J. S. Dray on pp. 12–14. Is it enough? Perhaps (Holt 1999)."))


class Files:
    def write_doc(self, doc):
        self.doc = doc

    def doc_key(self, work, section):
        return f"{work}/{section}"


def _said(text, paper=False):
    more = [("x", "One (Ab 2001). Two (Cd 2002). Three (Ef 2003).")] if paper else []
    return [s for _, s in as_written.sentences([("b", text), *more], [])[0][1]]


@pytest.mark.parametrize("text, count", [
    ("Mr. Dray met Dr. Holt. They spoke.", 2), ("J. S. Dray wrote it. W.E.B. Holt read it.", 2), ("See p. 5. Then stop.", 2),
    ("No. He would not.", 2), ("No. 5 is alive.", 1), ("It ends in Nov. Then it snows.", 2), ("He waited… and waited.", 1),
    ("1. The first point.", 1), ('"Is it you?" she asked.', 1), ("Older than I. She left.", 2),
    ("He waited . . . and then he left. . . . She stayed.", 2), ("A lamp . . .", 1), ("He fired. .22 rounds fell.", 2)])
def test_sentences(text, count):
    found = as_written.split(text)
    assert len(found) == count and " ".join(found) == text


def test_a_long_sentence_is_not_cut_inside_a_citation():
    text = "word, " * 50 + "claim (" + "; ".join(f"Holt {y}" for y in range(1990, 2004)) + "), and " + "more, " * 20 + "end."
    found = as_written.split(text)
    assert len(found) > 1 and all(s.count("(") == s.count(")") for s in found)


@pytest.mark.parametrize("text, said", [
    ("Use tools, e.g. a lamp, i.e. light.", "Use tools, for example a lamp, that is light."),
    ("Lamps, wicks, etc.", "Lamps, wicks, et cetera."), ("From 1914–1918, on pp. 3–5.", "From 1914 to 1918, on pages 3 to 5."),
    ("Look at https://example.org/a?b=1 for more.", "Look at for more."), ("He came home (in 1945).", "He came home (in 1945)."),
    ("He had a .22 rifle , and waited . . . and then left .", "He had a .22 rifle, and waited… and then left."),
    ("The sign 灯 means lamp.", "The sign means lamp.")])
def test_what_is_said(text, said):
    assert _said(text) == [said]


def test_citations_are_left_out_of_papers_only():
    book = "The letter (London, 1890) was lost."
    assert _said(book) == [book]
    assert _said(book, paper=True) == ["The letter was lost."]
    assert _said("It ended early (June 1945).", paper=True) == ["It ended early (June 1945)."]


def _prepared(rules=()):
    files = Files()
    outcome, _ = gate_source(files, SectionDoc("w", "s", TextLayer("en", blocks=tuple(Block(b, t) for b, t in PAPER))),
                             list(rules), "now")
    assert outcome.passed
    return files.doc


def test_read_along_shows_the_citations_the_narration_leaves_out():
    doc = _prepared([("Tanner", "Tan-ner")])
    sents = render_input(doc, [], VoicePreset.single("x", "e"), "k").sentences
    assert [s.text for s in sents] == ["Trust is learned.", "It is lost quickly.", "Tan-ner and others (2011) disagree.",
                                       "See for example the work of J. S. Dray on pages 12 to 14.", "Is it enough?", "Perhaps."]
    _, spans, total = R.layout([(s.block_id, s.index, len(s.text) / 10) for s in sents], sentence_gap_s=0.1, block_gap_s=0.5)
    align = R.alignment_doc(work_id="w", section_id="s", audio_key="a", preset_hash="p", duration_s=total, spans=spans,
                            texts={s.index: s.text for s in sents})
    paragraphs, timed = read_along(doc, [("Tanner", "Tan-ner")], align)
    assert timed and [(p.block_id, " ".join(s.text for s in p.sentences)) for p in paragraphs] == list(PAPER)
    starts = [s.start_s for p in paragraphs for s in p.sentences]
    assert starts == sorted(starts) and len(paragraphs[0].sentences) == 3


def test_a_translated_text_is_prepared_as_before():
    lines = [("b1", "See p. 5. He left (Holt 1999)."), ("b2", "One. Two.")]
    speech, sentences = speech_prep.prepare(lines, [])
    assert speech == lines and [s.text for s in sentences] == ["See p.", "5.", "He left (Holt 1999).", "One.", "Two."]
