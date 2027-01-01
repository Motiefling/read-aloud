"""Short titles -> English, one request each, all at once. What can't be used is asked again at the retry
temperatures; a title that still isn't usable is left out of the answer."""

from __future__ import annotations

from typing import Callable, Iterable, Mapping

from ...glossary import Term, same_script, terms_in
from ...ports.translation import GenerationRequest, TranslationEngine
from ...titles import usable
from . import prompts
from .stage import TranslateParams

MAX_TOKENS = 64


def _clean(text: str) -> str:
    line = next((x.strip() for x in text.splitlines() if x.strip()), "")
    return line.strip("\"“”*# ").rstrip(".").strip() if not line.endswith("...") else line.strip("\"“”*# ")


def translate_titles(titles: list[tuple[str, str]], engine: TranslationEngine, params: TranslateParams = TranslateParams(),
                     *, normalize: Callable[[str], str] | None = None,
                     glossary: Mapping[str, Iterable[Term]] | None = None) -> dict[str, str]:
    """``glossary``: the pinned terms for each title, by its id."""
    left = {id: normalize(t) if normalize else t for id, t in titles}
    asks = {id: prompts.with_glossary(text, terms_in(text, same_script((glossary or {}).get(id, ()), normalize))) for id, text in left.items()}
    out: dict[str, str] = {}
    block = params.token_block and engine.capabilities.supports_token_block
    for temperature in (params.temperature, *params.retry_temperatures):
        if not left:
            break
        asked = list(left)
        answers = engine.generate([GenerationRequest(
            messages=prompts.messages("title_v1", asks[id]), temperature=temperature, top_p=params.top_p, top_k=params.top_k,
            repetition_penalty=params.repetition_penalty, max_tokens=MAX_TOKENS, seed=params.seed, token_block=block)
            for id in asked])
        for id, answer in zip(asked, answers):
            english = _clean(answer.text)
            if answer.finish_reason != "length" and usable(english):
                out[id] = english
                del left[id]
    return out
