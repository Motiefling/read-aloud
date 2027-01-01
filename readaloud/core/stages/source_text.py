"""What the model is given of a chapter: its source blocks without the site's own text, with the translate-stage rules
applied. The gate compares the translation with the same text, so an ad that was taken out isn't missed in the English."""

from __future__ import annotations

import re
from functools import lru_cache
from typing import Iterable, Sequence

from ...base.models import Block, SectionDoc
from ..glossary import change_text
from ..rules.replacements import Rule, apply_pre_replacements


@lru_cache(maxsize=16)
def _junk(patterns: tuple[str, ...]) -> re.Pattern | None:
    return re.compile("|".join(f"(?:{p})" for p in patterns)) if patterns else None


def without_junk(text: str, patterns: Sequence[str]) -> str:
    """``patterns``: regular expressions for ads and page navigation. Matched inside one paragraph; ``^`` and ``$`` are its
    ends."""
    junk = _junk(tuple(patterns))
    return junk.sub("", text).strip() if junk and junk.search(text) else text


def to_translate(doc: SectionDoc, rules: Iterable[Rule], junk: Sequence[str] = (), *, terms_in_text: bool = False) -> list[Block]:
    """Every block keeps its place; one that was nothing but junk is empty. Pinned terms aren't put into the text: the model gets
    them beside it (``core/glossary.py``), unless ``terms_in_text`` (for a worker that doesn't know the glossary)."""
    rules, change = list(rules), apply_pre_replacements if terms_in_text else change_text
    return [Block(b.id, change(without_junk(b.text, junk), rules)) for b in doc.source.blocks]
