"""Pinned terms, and the words the token block made the model guess."""

from readaloud.core.glossary import change_text, is_term, same_script, split_rules, terms_in
from readaloud.core.ports.translation import EngineCapabilities, ForcedChoice, GenerationResult
from readaloud.core.stages.translate import TranslateParams, translate_section, translate_titles
from readaloud.core.stages.translate.guesses import Guesses, as_written

from .test_translate_stage import BLOCKS, FakeEngine, english_for

TO_SIMPLIFIED = str.maketrans("檮嬰張風", "梼婴张风")


def simplified(text):
    return text.translate(TO_SIMPLIFIED)


def test_only_a_translation_of_chinese_words_is_a_term():
    assert is_term(("元婴", "Nascent Soul"))
    for other in (("元婴", ""), ("元婴", " "), ("師父", "师傅"), ("元婴", "Nascent Soul期"), ("&#", "and"), ("Qi", "chi")):
        assert not is_term(other), other
    assert split_rules([("本章完", ""), ("元婴", "Nascent Soul")]) == ([("元婴", "Nascent Soul")], [("本章完", "")])


def test_both_scripts_are_one_entry_and_the_first_wins():
    assert same_script([("檮杌", "Taowu"), ("梼杌", "Tao Wu"), (" ", "x")], simplified) == [("梼杌", "Taowu")]


def test_a_term_inside_a_longer_one_is_only_listed_if_it_also_stands_alone():
    terms = [("逸风", "Yifeng"), ("张逸风", "Zhang Yifeng"), ("元婴", "Nascent Soul")]
    assert terms_in("张逸风笑了。", terms) == [("张逸风", "Zhang Yifeng")]
    assert terms_in("张逸风笑了。逸风哥！", terms) == [("张逸风", "Zhang Yifeng"), ("逸风", "Yifeng")]


def test_the_model_gets_the_terms_of_its_own_paragraphs_in_front_of_them():
    eng = FakeEngine()
    out = translate_section(BLOCKS, eng, TranslateParams(), glossary=[("葉默", "Ye Mo"), ("元嬰", "Nascent Soul")],
                            normalize=lambda t: t.replace("葉", "叶"))
    message = eng.requests[0][0]
    assert message.startswith("Use these translations for these names and terms:\n叶默 = Ye Mo\n\n[1] ")
    assert "Nascent Soul" not in message and out.report.ok


def test_without_terms_the_request_is_as_before():
    eng = FakeEngine()
    translate_section(BLOCKS, eng, TranslateParams(), glossary=[("元婴", "Nascent Soul")])
    assert eng.requests[0][0].startswith("[1] ")


def test_a_title_gets_its_own_books_terms():
    asked = []

    class Engine:
        capabilities = EngineCapabilities()

        def generate(self, requests):
            asked.extend(r.messages[-1]["content"] for r in requests)
            return [GenerationResult("A Title", "stop") for _ in requests]
    translate_titles([("a", "张逸风来了"), ("b", "张逸风走了")], Engine(), glossary={"a": [("張逸風", "Zhang Yifeng")]}, normalize=simplified)
    assert "张逸风 = Zhang Yifeng" in asked[0] and asked[0].endswith("\n\n张逸风来了")
    assert asked[1] == "张逸风走了"


CHAPTER = ["剑上浮现出梼杌的虚影。", "梼杌怒吼一声，那元婴修士退了。", "元婴修士和梼杌对视，元婴之力涌现。"]


def test_a_rule_for_part_of_a_term_leaves_the_term_alone():
    rules = [("张", ""), ("张逸风", "Zhang Yifeng"), ("张逸风大人", "大人"), ("风", "風")]
    assert change_text("张三见张逸风。张逸风大人来了，风起。", rules) == "三见张逸风。大人来了，風起。"


def test_a_guess_knows_how_the_site_writes_it():
    guess = lambda original: as_written("张逸风", [("無", "无"), (original, "是张逸风来")])
    assert guess("是張逸風來") == "張逸風" and guess("是张逸风来") == "" and guess("是張逸風來了") == ""


def _guesses(answer, *wanted, pinned=()):
    """``wanted``: (the English it was replaced by, what the model wanted)"""
    g = Guesses("\n".join(CHAPTER), pinned)
    g.add(answer, CHAPTER, [ForcedChoice(answer.index(english), w if isinstance(w, bytes) else w.encode()) for english, w in wanted])
    return {x.source: x for x in g.most_frequent()}


def test_a_guess_is_found_in_its_paragraph_as_a_whole_word():
    answer = "[1] The shadow of Zouju appeared on the sword.\n[2] Tiaomu roared, and the infant cultivator drew back.\n[3] Nothing."
    got = _guesses(answer, ("Zouju", "梼"), ("Tiaomu", "梼"), ("infant", "婴"))
    assert {k: v.times for k, v in got.items()} == {"梼杌": 2, "元婴": 1}
    assert got["梼杌"].context == CHAPTER[0] and got["梼杌"].english == "The shadow of Zouju appeared on the sword."


def test_a_rare_character_that_comes_in_pieces_is_found_too():
    answer = "[1] The shadow of Zouju appeared.\n[2] x\n[3] y"
    assert set(_guesses(answer, ("Zouju", "梼".encode()[:2]))) == {"梼杌"}


def test_what_is_pinned_or_not_in_the_paragraph_is_left_out():
    answer = "[1] The shadow of Zouju appeared.\n[2] x\n[7] Stray."
    assert _guesses(answer, ("Zouju", "梼"), pinned=[("梼杌", "Taowu")]) == {}
    assert _guesses(answer, ("Zouju", "龙"), ("Stray", "梼")) == {}


def test_the_stage_asks_for_them_only_if_the_engine_can_tell():
    asked = []

    class Engine(FakeEngine):
        def generate(self, requests):
            asked.extend(r.report_forced for r in requests)
            out = super().generate(requests)
            return [GenerationResult(r.text, r.finish_reason, forced=(ForcedChoice(r.text.index("[4] ") + 4, "叶默".encode()),)) for r in out]
    eng = Engine()
    translate_section(BLOCKS, eng, TranslateParams())
    eng.capabilities = EngineCapabilities(supports_token_block=True, reports_forced_choices=True)
    out = translate_section(BLOCKS, eng, TranslateParams())
    translate_section(BLOCKS, eng, TranslateParams(log_guesses=False))
    assert asked == [False, True, False]
    assert [g.source for g in out.guesses] == ["叶默"]


def test_a_block_without_its_term_is_asked_again_once_and_only_a_better_answer_is_taken():
    def run(second):
        eng = FakeEngine(sabotage=lambda msg, lines, temp, n: None if n == 1 else
                         "\n".join(f"[{k}] {second if '叶默' in t else english_for(t)}" for k, t in lines))
        return translate_section(BLOCKS, eng, TranslateParams(), glossary=[("叶默", "Ye Mo")])
    good = "Paragraph four: Ye Mo took a deep breath and then took one step forward."
    out = run(good)
    assert [c["role"] for c in out.calls] == ["batch", "term_retry"]
    assert out.blocks[3][1] == good and out.report.ok
    assert out.calls[0]["message"].startswith("[1] ")                 # as the regression analysis reads it
    first = english_for(BLOCKS[3][1])
    assert run("Paragraph four: he took a deep breath and then took one step forward.").blocks[3][1] == first
    assert run("Ye Mo 叶默 took a deep breath and then took one step forward.").blocks[3][1] == first
