"""Where a chapter's translation stops (D50). Made-up text."""

import pytest

from readaloud.base.models import Block, SectionDoc, TextLayer
from readaloud.core.stages.source_text import left_out, to_translate
from readaloud.core.stages.stop_points import StopPoints

STORY = [f"他走進了第{n}個房間，看見了那盞燈。" for n in "一二三四五六"]


def _first(paragraphs, *texts, after=0.5):
    return StopPoints(texts, after).first(paragraphs)


@pytest.mark.parametrize("note, stop", [
    ("-----------", "-----"), ("PS：今天還有一更。", "ps:"), ("　　（ＰＳ：謝謝大家）", "(PS"), ("作者的話：明天請假", "作者的話"),
])
def test_width_case_and_indent_do_not_matter(note, stop):
    assert _first([*STORY, note, "謝謝。"], stop) == (6, stop)


def test_only_a_start_counts():
    assert _first([*STORY, "他說PS：是什麼？"], "PS:") is None
    assert _first([*STORY, "---"], "-----") is None


def test_a_divider_near_the_top_is_no_author_note():
    assert _first([STORY[0], "-----", *STORY[1:]], "-----") is None
    assert _first([STORY[0], "-----", *STORY[1:], "-----", "謝謝。"], "-----") == (7, "-----")
    assert _first([STORY[0], "-----", *STORY[1:]], "-----", after=0) == (1, "-----")


def test_what_follows_keeps_its_place_but_is_empty():
    doc = SectionDoc("w", "s", TextLayer("zh", blocks=tuple(Block(f"b{i}", t) for i, t in enumerate([*STORY, "-----", "房間謝謝"]))))
    stops = StopPoints(("-----",))
    sent = to_translate(doc, [("房間", "屋子")], (), stops)
    assert [b.id for b in sent] == [b.id for b in doc.source.blocks]
    assert [b.text for b in sent] == [t.replace("房間", "屋子") for t in STORY] + ["", ""]
    assert left_out(doc, (), stops) == {"from": "b6", "stop": "-----"}
    assert left_out(doc, (), StopPoints()) is None and to_translate(doc, [])[7].text == "房間謝謝"


def test_a_term_is_left_in_the_text_up_to_the_stop_point():
    doc = SectionDoc("w", "s", TextLayer("zh", blocks=(Block("a", "张逸风来了，他看见了那盏灯。"), Block("b", "PS: 张逸风谢谢"))))
    for in_text, first in ((False, "张逸风来了，他看见了那盏灯。"), (True, "Zhang Yifeng来了，他看见了那盏灯。")):
        sent = to_translate(doc, [("张", ""), ("张逸风", "Zhang Yifeng")], (), StopPoints(("PS:",)), terms_in_text=in_text)
        assert [b.text for b in sent] == [first, ""]
