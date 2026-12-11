"""The validate checks on known-bad outputs. Synthetic cases (committed) mirror each failure seen
in the regression runs; test_real_failures.py replays the real outputs when they're present."""

from readaloud.core.stages.speech_prep import prepare, strip_tone_marks
from readaloud.core.validation import check_block, validate_speech, validate_translation

SRC = "他看着远方的山峰，心中涌起一股难以言喻的感慨，仿佛过去的一切都在这一刻重新浮现在眼前。"   # 44 characters
GOOD = ("He gazed at the distant peaks, and an indescribable feeling welled up in his heart, as if "
        "everything from the past had resurfaced before his eyes in this one moment.")


def checks(src, out):
    return [c for c, _ in check_block(src, out)]


def test_a_good_block_passes():
    assert checks(SRC, GOOD) == []


def test_missing_block():
    assert checks(SRC, None) == ["missing"]
    assert checks(SRC, "   ") == ["missing"]


def test_leftover_chinese_and_cjk_punctuation():
    assert "cjk" in checks(SRC, GOOD + " 他说。")
    assert "cjk" in checks(SRC, GOOD.replace(",", "，"))


def test_pinyin_mode():
    out = "Tā kànzhe yuǎnfāng de shānfēng, xīnzhōng yǒngqǐ yī gǔ nányǐ yányù de gǎnkǎi, fǎngfú guòqù."
    assert "pinyin_mode" in checks(SRC, out)


def test_too_short_and_misnumbered_content():
    # waterlock's misnumbering: a neighbour's short line filed under this number
    assert set(checks(SRC, "He nodded.")) >= {"too_short", "length_band"}
    # and the reverse: this block got two paragraphs' worth of text
    assert "length_band" in checks("他点了点头，转身离开了房间。", GOOD + " " + GOOD + " " + GOOD)


def test_character_loop_like_the_real_liiii_failure():
    out = "Then he said, \"L" + "i" * 400
    assert "char_loop" in checks(SRC, GOOD + " " + out)
    assert "char_loop" in checks(SRC, GOOD + " " + "so, " * 20)


def test_repeated_sentence_inside_a_block():
    s = "The wind howled across the empty plain. "
    assert "repeated" in checks(SRC, GOOD + " " + s * 3)


def test_near_duplicate_across_neighbours_like_a_retry_adding_text_twice():
    src = [("s1.b1", SRC), ("s1.b2", SRC)]
    dup = {"s1.b1": GOOD, "s1.b2": GOOD.replace("this one moment", "this single moment")}
    rep = validate_translation(src, dup)
    assert rep.by_check() == {"near_duplicate": 2}
    assert rep.failed_blocks() == ["s1.b1", "s1.b2"]
    ok = validate_translation(src, {"s1.b1": GOOD, "s1.b2": "Then he turned away and walked back down the "
                                                           "mountain path without another word to anyone."})
    assert ok.ok


def test_every_block_must_be_covered():
    rep = validate_translation([("a", SRC), ("b", SRC)], {"a": GOOD})
    assert [(f.block_id, f.check) for f in rep.findings] == [("b", "missing")]


def test_speech_gate():
    rep = validate_speech([("a", "Lín Fēng smiled."), ("b", "He ordered a café au lait."), ("c", "说"), ("d", " ")])
    assert {(f.block_id, f.check) for f in rep.findings} == {("a", "tone_pinyin"), ("c", "cjk")}   # empty is allowed


def test_speech_prep_strips_tone_marks_and_splits_sentences():
    assert strip_tone_marks("Lín Fēng ordered a café.") == "Lin Feng ordered a café."
    speech, sentences = prepare([("b1", "Lín Fēng smiled. Qi rose! He left?"), ("b2", "Done.")], [("Qi", "Chee")])
    assert speech == [("b1", "Lin Feng smiled. Chee rose! He left?"), ("b2", "Done.")]
    assert [(s.block_id, s.index, s.text) for s in sentences] == [
        ("b1", 0, "Lin Feng smiled."), ("b1", 1, "Chee rose!"), ("b1", 2, "He left?"), ("b2", 3, "Done.")]
    assert validate_speech(speech).ok


def test_long_sentences_are_split_for_kokoro():
    long = ", ".join(["the river ran on"] * 60) + "."
    _, sentences = prepare([("b", long)], [], max_sentence_chars=200)
    assert len(sentences) > 1 and all(len(s.text) <= 200 for s in sentences)
    assert " ".join(s.text for s in sentences).replace("  ", " ") == long


def test_separator_lines_and_boilerplate_rules_dont_fail_the_gate():
    """Found in the gaming-mode rehearsal: 22 of 60 chapters bounced to 'error' because a
    full-width separator ("－－－－－－") counted as CJK and a speech rule that deletes
    "(To be continued.)" left an empty block."""
    src = [("b1", "－－－－－－"), ("b2", SRC), ("b3", "(未完待續。)")]
    out = {"b1": "－－－－－－", "b2": GOOD, "b3": "(To be continued.)"}
    assert validate_translation(src, out).ok
    speech, _ = prepare([(b, out[b]) for b, _ in src], [("(To be continued.)", "")])
    assert speech[0] == ("b1", "------")
    assert validate_speech(speech).ok
    # Chinese characters are never silently dropped by speech prep: they still fail the gate
    leaked, _ = prepare([("b", "He said 你好「」.")], [])
    assert [f.check for f in validate_speech(leaked).findings] == ["cjk"]
