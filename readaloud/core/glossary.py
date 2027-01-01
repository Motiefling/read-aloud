"""The glossary: names and terms with one fixed translation, and the terms the model had to guess.

A translate-stage rule that gives Chinese words an English translation is a **pinned term**. It isn't put into the Chinese
text like other rules: the model gets it as a line "元婴 = Nascent Soul" above the paragraphs it occurs in. With the English
word already in the text, the repetition penalty (which also counts the prompt) bent it into "Towu" or "Soul Formation"
(PERF_LOG 2027-01-01). Rules that take something out, or put other Chinese in its place, still change the text.
"""

from __future__ import annotations

import re
from typing import Callable, Iterable, Sequence

from .rules.replacements import Rule
from .validation.patterns import CJK, IDEOGRAPH

Term = tuple[str, str]           # (Chinese, English)


def is_term(rule: Rule) -> bool:
    find, use = rule
    return bool(IDEOGRAPH.search(find) and use.strip() and not CJK.search(use))


def split_rules(rules: Iterable[Rule]) -> tuple[list[Term], list[Rule]]:
    """(the pinned terms, the rules that change the text)"""
    terms: list[Term] = []
    others: list[Rule] = []
    for rule in rules:
        (terms if is_term(rule) else others).append(rule)
    return terms, others


_MARK = 0xF0000                  # private characters that no text has


def change_text(text: str, rules: Iterable[Rule]) -> str:
    """The rules that aren't pinned terms, applied to the text. Longest first counts for all of them together: a rule that
    takes out 张 leaves the term 张逸风 alone."""
    kept: list[str] = []

    def keep(m: re.Match) -> str:
        kept.append(m.group(0))
        return chr(_MARK + len(kept) - 1)
    for rule in sorted((r for r in rules if r[0]), key=lambda r: len(r[0]), reverse=True):
        text = re.sub(re.escape(rule[0]), keep if is_term(rule) else (lambda _, use=rule[1]: use), text, flags=re.IGNORECASE)
    for i in reversed(range(len(kept))):
        text = text.replace(chr(_MARK + i), kept[i])
    return text


def same_script(terms: Iterable[Term], normalize: Callable[[str], str] | None) -> list[Term]:
    """The terms in the characters the model's text has, so 檮杌 and 梼杌 are one entry. The first of two wins: a book's own
    terms come before those for every book."""
    out: dict[str, str] = {}
    for chinese, english in terms:
        chinese = chinese.strip()
        if chinese:
            out.setdefault(normalize(chinese) if normalize else chinese, english.strip())
    return list(out.items())


def terms_in(text: str, terms: Sequence[Term]) -> list[Term]:
    """Those that occur in the text, longest first. One that only occurs inside a longer one is left out."""
    found = []
    for chinese, english in sorted(terms, key=lambda t: len(t[0]), reverse=True):
        if chinese in text:
            found.append((chinese, english))
            text = text.replace(chinese, "\n")
    return found


def missing_in(translation: str, source: str, terms: Sequence[Term]) -> int:
    """How many of the terms in the source don't have their translation. Not always a mistake: "he" can stand for a name."""
    return sum(english.lower() not in translation.lower() for _, english in terms_in(source, terms))


def is_pinned(words: Iterable[str], terms: Iterable[Term]) -> bool:
    """``words``: one word in the scripts it is known in."""
    words = [w for w in words if w]
    return any(word in chinese or chinese in word for chinese, _ in terms for word in words)
