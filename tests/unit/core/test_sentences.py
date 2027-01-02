"""Where a sentence ends for the narrator (D60)."""

import pytest

from readaloud.core.stages.speech_prep import prepare


@pytest.mark.parametrize("text, sentences", [
    ("Mr. Lin met J. Chen. They left.", ["Mr. Lin met J. Chen.", "They left."]),
    ('"Stop!" she said. "Why?" He left.', ['"Stop!" she said.', '"Why?"', "He left."]),
    ("He waited... and left. Then... Nothing.", ["He waited... and left.", "Then...", "Nothing."]),
    ("So do I. He left.", ["So do I.", "He left."]),
    ("\u201cGo home.\u201d \u201cNo.\u201d", ["\u201cGo home.\u201d", "\u201cNo.\u201d"]),
    ("It cost 3.5 silver! Too much", ["It cost 3.5 silver!", "Too much"]),
    ("", [])])
def test_sentences(text, sentences):
    assert [s.text for s in prepare([("b", text)], [])[1]] == sentences


def test_lines_that_come_one_sentence_each_stay_so():
    assert [s.text for s in prepare([("b", "See Fig. Two. ok\nNext one.\n")], [])[1]] == ["See Fig. Two. ok", "Next one."]
