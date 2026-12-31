"""The sites' own text, left out of what the model is given (made-up paragraphs around it)."""

import pytest

from readaloud.base.config.translation import SITE_JUNK
from readaloud.base.models import Block, SectionDoc, TextLayer
from readaloud.core.stages.source_text import to_translate, without_junk

LINE = "他推開門，走進了院子。"


@pytest.mark.parametrize("junk", [
    "仟仟尛哾", "仟韆仦哾", "看書菈", "琇書網", "全文字無廣告", "（全文字電子書免費下載）", "中文網", "新筆趣閣", "本章未完，請翻頁",
    "レwww.siluke.com思路客レ", "【更新的章節最完整全面，無錯內容修復最及時，由於緩存原因推薦瀏覽器訪問官網】",
    "網站轉碼內容不完整，退出轉碼頁面。或者下載更好體驗，歡迎您！！！"])
def test_junk_after_a_sentence(junk):
    assert without_junk(LINE + junk, SITE_JUNK) == LINE


@pytest.mark.parametrize("junk", [
    "中文网", "某某中文網，最快更新某書最新章節！", "一秒記住【某站】，精彩無彈窗免費閱讀！", "手機請訪問：", "本章未完，点击下一页继续",
    "#每次出現驗證，請不要使用無痕模式！"])
def test_whole_paragraphs(junk):
    assert without_junk(junk, SITE_JUNK) == ""


@pytest.mark.parametrize("story", [
    LINE, "他開了一家中文網站，生意不錯。", "她在手機上看書喇叭忽然響了。", "「請記住我說的話。」", "他用搜索引擎找到了那家書網。",
    "這座城裡，最快更新的是招牌。", "【系統提示：任務完成】", "他說今天的更新就到這裡。"])
def test_story_text_stays(story):
    assert without_junk(story, SITE_JUNK) == story


def test_every_paragraph_keeps_its_place_and_rules_come_after():
    doc = SectionDoc("w", "s", TextLayer("zh", blocks=(Block("b1", LINE + "看書菈"), Block("b2", "中文網"))))
    assert to_translate(doc, [("院子", "庭院")], SITE_JUNK) == [Block("b1", "他推開門，走進了庭院。"), Block("b2", "")]
    assert to_translate(doc, []) == list(doc.source.blocks)
