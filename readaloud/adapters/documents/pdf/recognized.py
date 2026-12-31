"""Mending text that was read from pictures of pages (OCR). Three things go wrong that never do in a file's own text: words
are "seen" in drawings and photographs, small words are glued to the next one ("ofthe", "asa"): in italics and tight lines the
gap is hard to see, and a word's size is only a guess from its width.
"""

from __future__ import annotations

import collections
import re
import statistics
from typing import Sequence

from .model import Line
from .words import _is_word, english_words

NOISE = "not text"
_JUNK = re.compile(r"[\\|@=<>{}\[\]~^*#$%+/_©®°—]")          # hardly ever in prose
_TOKEN = re.compile(r"\b[A-Za-z]?[a-z]{2,}\b|\b[Oo]f[A-Z][a-z]+\b")
_GLUED = re.compile(r"([Oo]f|to|in|as|is)([A-Za-z][a-z]{2,})|([a-z]{2,})(a)")
_READS = 0.72                    # the share of real words from which on a line is prose
_POOR, _HOPELESS = 0.55, 0.4     # what two doubtful lines together, and one alone, must stay below to go


def even_sizes(raw: dict) -> dict:
    """Gives all words of a line the line's size. A "1" is narrow, so it is guessed to be small, and would be left out as
    a note number. Real note numbers aren't lost sight of by this: they come glued to their word, in its size."""
    for block in raw.get("blocks", []):
        for ln in block.get("lines", []):
            sizes = [s["size"] for s in ln["spans"] if s["text"].strip()]
            for s in ln["spans"] if sizes else []:
                s["size"] = statistics.median(sizes)
    return raw


def mend(pages: Sequence[list[Line]]) -> None:
    words = english_words()
    for lines in pages:
        for ln in lines:
            ln.text = _TOKEN.sub(lambda m: _apart(m[0], words), ln.text)
    known = collections.Counter(t.lower() for lines in pages for ln in lines for t in re.findall(r"[A-Za-z']{4,}", ln.text))
    for lines in pages:
        _drop_noise([ln for ln in lines if not ln.drop and ln.text.strip()], known, words)


def _apart(token: str, words: frozenset[str]) -> str:
    m = None if _is_word(token, words) else _GLUED.fullmatch(token)
    a, b = (m[1] or m[3], m[2] or m[4]) if m else ("", "")
    return f"{a} {b}" if m and _is_word(a, words) and (b == "a" or _is_word(b, words)) else token


def _wordlike(token: str) -> bool:
    """By its shape, since letters are misread: "Cottege" counts, "VSvA" doesn't."""
    if not 2 <= len(token) <= 16 or not re.search(r"[aeiouy]", token.lower()):
        return False
    rest = token[1:]
    return (rest == rest.lower() or rest == rest.upper()) and not (token.isupper() and len(token) > 12)


def _score(text: str, known: collections.Counter, words: frozenset[str]) -> float:
    """About 1 for prose, about 0 for noise. A name counts if it comes back in the document. That tells "Babbage" from
    the places on a map, which are real words too, but each is there once."""
    tokens = re.findall(r"[A-Za-z']{2,}", text)
    if not tokens:
        return 0.0
    good = 0
    for t in tokens:
        if not (t.islower() or t.isupper() or (t[0].isupper() and t[1:].islower())):
            continue                              # "oF", "eS": in the dictionary, but nobody sets them that way
        low = t.strip("'").lower()
        good += _is_word(low, words) or (len(low) >= 4 and t[0].isupper() and _wordlike(t) and known[low] >= 3)
    score = good / len(tokens) - 2 * len(_JUNK.findall(text)) / len(text)
    return min(score, 0.5) if len(tokens) < 3 else score          # one or two words are no evidence either way


def _drop_noise(live: list[Line], known: collections.Counter, words: frozenset[str]) -> None:
    """Noise comes in runs of lines. A single odd line in the middle of prose, "(see fig. 2).", is real."""
    scores = [_score(ln.text.strip(), known, words) for ln in live]
    runs: list[list[int]] = []
    for i, s in enumerate(scores):
        if s < _READS:
            if runs and runs[-1][-1] == i - 1:
                runs[-1].append(i)
            else:
                runs.append([i])
    for run in runs:
        best = max(scores[i] for i in run)
        if len(run) >= 3 or best < _HOPELESS or (len(run) == 2 and best < _POOR):
            for i in run:
                live[i].drop = NOISE
