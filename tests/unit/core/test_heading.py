"""What is said before a chapter: number and title, once."""

import pytest

from readaloud.base.models import SectionDoc, TextLayer
from readaloud.core.stages.heading import to_say, wanted

TEXT = ["The gate opened.", "It rained."]


@pytest.mark.parametrize("title, english, number, said", [
    ("第五百九十六章 北斗七星", "Chapter 596: The Big Dipper", 596, "Chapter 596: The Big Dipper."),
    ("第295章 愛美人", "Chapter 295: Who Is the Ant?", 1249, "Chapter 295: Who Is the Ant?"),     # its own number, not the place
    ("第338章 豪门齐出", "Chapter 338:豪门齐出", 338, "Chapter 338."),                             # half translated by the old app
    ("第338章 豪门齐出", None, 340, "Chapter 338."),                                              # no translation yet
    ("第七章", "Chapter 7", 7, "Chapter 7."),
    ("北斗七星", "The Big Dipper", 12, "The Big Dipper."),                                       # no number of its own
    ("北斗七星", None, 12, "Chapter 12."),
    ("Untitled", "Untitled", 85, "Chapter 85."),
    (None, None, 85, "Chapter 85."),
    (None, None, None, ""),
    ("Untitled", "221 I'm in Charge Here", 221, "Chapter 221: I'm in Charge Here."),
    ("x", "100 Years Later", 3, "100 Years Later."),
    ("x", "Chapter 480 - Not Allowed to Enter", 480, "Chapter 480: Not Allowed to Enter."),
    ("Chapter 3: Rain (Part 1)", None, 3, "Chapter 3: Rain (Part 1)."),                            # a book that was in English
    ("林風", "Lín Fēng", 4, "Chapter 4."),
])
def test_what_is_said(title, english, number, said):
    assert to_say(title, english, number, TEXT) == said


@pytest.mark.parametrize("lines, said", [
    (["Chapter 217: Si Shengnv", "She sat."], ""),                         # the model's own translation of the heading differs
    (["Chapter 2170 was long."], "Chapter 217: Illegitimate Daughter."),
    (["Illegitimate Daughter", "She sat."], "Chapter 217."),
    ([], "Chapter 217: Illegitimate Daughter."),
])
def test_what_the_text_begins_with_is_not_said_twice(lines, said):
    assert to_say("第217章 私生女", "Chapter 217: Illegitimate Daughter", 217, lines) == said


def test_a_title_without_a_number_that_the_text_begins_with():
    assert to_say("Author's Note", None, 9, ["Author’s Note", "Hello."]) == ""


def test_files_people_add_are_left_alone():
    assert wanted(SectionDoc("w", "s", TextLayer("zh"))) and not wanted(SectionDoc("w", "s", TextLayer("en"), meta={"from": "upload"}))
