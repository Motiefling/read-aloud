"""Titles: the chapter's number is read here, the rest is translated and checked."""

import pytest

from readaloud.core import titles as T
from readaloud.core.ports.translation import EngineCapabilities, GenerationResult
from readaloud.core.stages.translate import TranslateParams, translate_titles


@pytest.mark.parametrize("title, number, rest", [
    ("第五百九十六章 北斗七星", 596, "北斗七星"), ("第十章：山門", 10, "山門"), ("第一百零三章山門", 103, "山門"),
    ("第兩千三百章 山門", 2300, "山門"), ("第二〇五章 山門", 205, "山門"), ("第12章、山門", 12, "山門"),
    ("第一萬零二十回 山門", 10020, "山門"), ("第七章", 7, ""), ("山門", None, "山門"), ("蘇莫 第1章 雙生武魂", 1, "雙生武魂"),
    ("上門龍婿 第2198章", 2198, ""), ("第一第027章 奪靈丹（二更求", 27, "奪靈丹"), ("第二卷 風雲 第十二章 山門", 12, "山門"),
    ("第三章 山門（求月票）", 3, "山門"), ("第三章 山門（上）", 3, "山門（上）"), ("第三章 山門（14", 3, "山門（14）"),
    ("第360章：焚風1！求月票！", 360, "焚風1！"), ("他第一回出手", None, "他第一回出手"), ("第一次見面", None, "第一次見面")])
def test_the_number_is_taken_from_the_title(title, number, rest):
    assert T.split(title) == (number, rest)


def test_which_titles_need_english():
    assert T.needs_english("第一章 山門", None) and T.needs_english("山門", "Chapter 596:北斗七星")
    assert not T.needs_english("山門", "The Gate")
    assert not any(T.needs_english(t, None) for t in (None, "", "Untitled", "Chapter 3"))
    assert (T.join(7, ""), T.join(7, "The Gate"), T.join(None, "The Gate")) == ("Chapter 7", "Chapter 7: The Gate", "The Gate")
    assert T.join(7, "extermination") == "Chapter 7: Extermination"


class Scripted:
    id = "scripted"
    capabilities = EngineCapabilities(supports_batching=True, supports_token_block=True)

    def __init__(self, answers):
        self.answers, self.asked = answers, []

    def generate(self, requests):
        self.asked.append([r.messages[-1]["content"] for r in requests])
        return [GenerationResult(text=self.answers[r.messages[-1]["content"]].pop(0), finish_reason="stop") for r in requests]


def test_what_is_not_usable_is_asked_again_and_then_left_out():
    engine = Scripted({"甲": ['"The Gate."\nNote: a gate'], "乙": ["北斗", "The Big Dipper"], "丙": ["", "???", "Běi Dǒu"]})
    out = translate_titles([("a", "甲"), ("b", "乙"), ("c", "丙")], engine, TranslateParams(retry_temperatures=(0.3, 0.9)))
    assert out == {"a": "The Gate", "b": "The Big Dipper"}
    assert engine.asked == [["甲", "乙", "丙"], ["乙", "丙"], ["丙"]]


def test_numbers_without_their_ten():
    from readaloud.core.titles import chinese_number
    assert [chinese_number(x) for x in ("一千零二一", "一百二三", "一百零五", "一千三百三十二", "一二三四",
                                           "一千一零零", "一千二零二", "一千零九零", "一千零三", "二千一百")] == [1021, 123, 105, 1332, 1234, 1100, 1202, 1090, 1003, 2100]
