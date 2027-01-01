"""Reading the model's first choices from vLLM's log probabilities."""

from readaloud.adapters.translation.vllm import VllmEngine
from readaloud.adapters.translation.vllm.forced import forced_choices
from readaloud.core.ports.translation import ForcedChoice, GenerationRequest


def token(written, first=None):
    def one(text, logprob):
        raw = text if isinstance(text, bytes) else text.encode()
        return {"token": raw.decode("utf-8", "replace"), "logprob": logprob, "bytes": list(raw)}
    return {**one(written, -3.0 if first else -0.1), "top_logprobs": [one(written, -3.0 if first else -0.1), one(first or "x", -0.2)]}


def choice(*tokens):
    content = b"".join(bytes(t["bytes"]) for t in tokens).decode()
    return {"message": {"content": content}, "logprobs": {"content": list(tokens)}}


def test_only_a_chinese_first_choice_counts_and_its_place_is_in_the_stripped_text():
    c = choice(token("\n"), token("The"), token(" ’", " “"), token(" Z", "梼"), token("ouju"), token(" big", " large"), token(",", "，"))
    text = c["message"]["content"].strip()
    assert forced_choices(c, text) == (ForcedChoice(5, "梼".encode()),)
    assert text[5:].startswith(" Zouju")


def test_the_first_piece_of_a_rare_character_counts_but_not_a_piece_of_other_signs():
    c = choice(token("A", "柍".encode()[:2]), token("B", "“".encode()[:2]))
    assert forced_choices(c, "AB") == (ForcedChoice(0, "柍".encode()[:2]),)


def test_an_answer_without_log_probabilities_has_none():
    assert forced_choices({"message": {"content": "A"}, "logprobs": None}, "A") == ()


def test_they_are_only_asked_for_with_the_token_block():
    ask = dict(messages=(), temperature=0.3, report_forced=True)
    engine = VllmEngine("http://127.0.0.1:1")
    assert engine._body(GenerationRequest(**ask, token_block=True))["top_logprobs"] == 2
    assert "logprobs" not in engine._body(GenerationRequest(**ask))
    assert "logprobs" not in engine._body(GenerationRequest(messages=(), temperature=0.3, token_block=True))
    assert not VllmEngine("http://127.0.0.1:1", token_block_loaded=False).capabilities.reports_forced_choices
