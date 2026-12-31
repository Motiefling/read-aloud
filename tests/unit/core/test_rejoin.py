"""Paragraphs cut in mid-sentence (made-up text; the shapes are those of the failed chapters of Dec 31)."""

from readaloud.base.models import Block, SectionDoc, TextLayer
from readaloud.core.edits import EDITS
from readaloud.core.stages.rejoin import JOINED, cuts, rejoined

FULL = "他推开门，走进了院子。"


def doc(*texts, meta=None):
    return SectionDoc("w", "s", TextLayer("zh", blocks=tuple(Block(f"s0001.b{i:04d}", t) for i, t in enumerate(texts, 1))),
                      meta=meta or {})


def test_a_word_cut_in_two():
    assert cuts([FULL, "既然是他先动手，我当然也不会客", "气。", FULL]) == [False, False, True, False]


def test_cut_at_a_comma_and_before_the_punctuation():
    assert cuts(["他看了一眼，", "转身走了。"]) == [False, True]
    assert cuts(["他看了一眼", "，转身走了。"]) == [False, True]
    assert cuts(["“你先回去吧", "”他说。"]) == [False, True]


def test_a_cut_into_three():
    assert cuts([FULL, "他回头，看着远处的", "山峰和", "河流。"]) == [False, False, True, True]


def test_a_short_piece_without_punctuation():
    assert cuts([FULL, "“不", "要过去！”"]) == [False, False, True]          # the quote is still open
    assert cuts([FULL, "一行人再次坐上马", "车，往南边去了。"]) == [False, False, True]
    assert cuts([FULL, "", "一行人再次坐上马", "车，往南边去了。"]) == [False, False, False, True]


def test_titles_verse_and_lists_without_punctuation():
    assert not any(cuts(["书名在此", "天刚亮，他就出门了。"]))                # at the top there is a title
    assert not any(cuts([FULL, "春风吹过山冈", "细雨落在池塘", "归人还在路上"]))
    assert not any(cuts([FULL, "作者：某某", "天刚亮，他就出门了。"]))


def test_a_forgotten_full_stop():
    other = "小梅站在门口，没有说话。"
    assert not any(cuts([other, "他坐下来，喝了一口茶", "小梅看着他，过了很久才开口问道。"]))      # starts as paragraphs here do
    assert not any(cuts([FULL, "他坐下来，喝了一口茶", "窗外的雨越下越大，" * 6 + "没有要停的意思。"]))    # too long for a rest
    assert cuts([other, "他坐下来，看着远处的", "小梅。"]) == [False, False, True]                      # too short not to be one


def test_stray_punctuation():
    assert not any(cuts(["他喝完了茶。、", "然后站起身来。"]))
    assert not any(cuts(["他喝完了茶。", "，然后站起身来。"]))
    assert not any(cuts(["他喝完了茶。", "”然后站起身来。"]))                  # nothing to close
    assert cuts(["“你喝完了茶？", "”她站起身来。"]) == [False, True]


def test_joining_twice_changes_nothing():
    bare = "他坐下来，喝了一口茶"
    d = doc(*[FULL] * 6, "他说，", "好。", bare, "便走。", "“你", "们都，", "过来。”")
    once = rejoined(d)
    assert rejoined(once) is once
    assert [p for b in once.source.blocks for p in once.meta[JOINED].get(b.id, [b.text])] == [b.text for b in d.source.blocks]


def test_the_sites_own_text_is_no_part_of_a_sentence():
    d = rejoined(doc(FULL, "他抬头，看着远处的某某网", "山峰。", "他回来了。某某网", "天黑了。"), junk=["某某网$"])
    assert [b.text for b in d.source.blocks] == [FULL, "他抬头，看着远处的山峰。", "他回来了。某某网", "天黑了。"]


def test_what_only_looks_cut():
    assert not any(cuts(["第十二章 风起云涌", FULL]))
    assert not any(cuts(["他沉声，缓缓说道", "“走吧。”"]))              # speech follows
    assert not any(cuts(["力量", "速度", "体质"]))                         # a list has no punctuation further in
    assert not any(cuts([FULL, "……", FULL]))
    assert not any(cuts([FULL, "第一，他来了", "第二章 归来"]))


def test_an_author_who_leaves_out_full_stops():
    assert not any(cuts(["他推开门，走进了院子", "院子里没有人，很安静"] * 6))


def test_the_document_keeps_the_first_id_and_the_pieces():
    d = rejoined(doc(FULL, "我当然，也不会客", "气。", FULL))
    assert [(b.id[-4:], b.text) for b in d.source.blocks] == [("0001", FULL), ("0002", "我当然，也不会客气。"), ("0004", FULL)]
    assert d.meta[JOINED] == {"s0001.b0002": ["我当然，也不会客", "气。"]}
    assert rejoined(d) is d                                                 # the lease and the result see the same text


def test_corrected_paragraphs_are_left_alone():
    d = doc("我当然，也不会客", "气。", meta={EDITS: {"s0001.b0002": {"was": "x", "by": "u", "at": "t"}}})
    assert rejoined(d) is d
