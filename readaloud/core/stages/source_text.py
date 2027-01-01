"""What the model is given of a chapter: its source blocks without the site's own text, with the translate-stage rules
applied. The gate compares the translation with the same text, so an ad that was taken out isn't missed in the English."""

from __future__ import annotations

import re
from functools import lru_cache
from typing import Iterable, Sequence

from ...base.models import Block, SectionDoc
from ..glossary import split_rules
from ..rules.replacements import Rule, apply_pre_replacements


@lru_cache(maxsize=16)
def _junk(patterns: tuple[str, ...]) -> re.Pattern | None:
    return re.compile("|".join(f"(?:{p})" for p in patterns)) if patterns else None


def without_junk(text: str, patterns: Sequence[str]) -> str:
    """``patterns``: regular expressions for ads and page navigation. Matched inside one paragraph; ``^`` and ``$`` are its
    ends."""
    junk = _junk(tuple(patterns))
    return junk.sub("", text).strip() if junk and junk.search(text) else text


def to_translate(doc: SectionDoc, rules: Iterable[Rule], junk: Sequence[str] = ()) -> list[Block]:
    """Every block keeps its place; one that was nothing but junk is empty. Pinned terms aren't put into the text: the model gets
    them beside it (``core/glossary.py``)."""
    _, rules = split_rules(rules)
    return [Block(b.id, apply_pre_replacements(without_junk(b.text, junk), rules)) for b in doc.source.blocks]
