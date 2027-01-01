"""Where the token block changed what the model would have written, read from a chat completion with log probabilities.

vLLM reports those of the raw model output, before the repetition penalty and the block, so the most likely token next to the
one that was written is the model's own first choice.
"""

from __future__ import annotations

from ....core.ports.translation import ForcedChoice
from ....core.validation.patterns import IDEOGRAPH

TOP_LOGPROBS = 2            # the first is always the token that was written


def _is_chinese(raw: bytes) -> bool:
    """A Chinese character, or the first piece of one (a rare character is several tokens)."""
    raw = raw.strip()
    return bool(IDEOGRAPH.search(raw.decode("utf-8", errors="ignore"))) or (0 < len(raw) < 3 and 0xE3 <= raw[0] <= 0xE9)


def forced_choices(choice: dict, text: str) -> tuple[ForcedChoice, ...]:
    """``text``: the answer as the caller gets it, without the space around it."""
    tokens = (choice.get("logprobs") or {}).get("content") or []
    written, out = b"", []
    lead = len(choice["message"]["content"] or "") - len((choice["message"]["content"] or "").lstrip())
    for token in tokens:
        first = max(token.get("top_logprobs") or [token], key=lambda t: t["logprob"])
        wanted = bytes(first.get("bytes") or [])
        if first["token"] != token["token"] and _is_chinese(wanted):
            at = len(written.decode("utf-8", errors="ignore")) - lead
            if 0 <= at < len(text):
                out.append(ForcedChoice(at, wanted))
        written += bytes(token.get("bytes") or [])
    return tuple(out)
