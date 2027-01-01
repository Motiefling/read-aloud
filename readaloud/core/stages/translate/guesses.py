"""Where the token block made the model guess: its first choice was to leave a word in Chinese, and it had to go on in
English. Those words are candidates for the glossary (``core/glossary.py``).

The engine gives the place in the answer and the (piece of the) character the model wanted. The paragraph number before that
place leads to the source paragraph, and the chapter itself shows how long the word is: 婴 is part of 元婴 if that is how it
nearly always occurs.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass, replace

from ...glossary import Term
from ...ports.translation import ForcedChoice
from ...validation.patterns import IDEOGRAPH
from .chunking import NUMBER_MARKER

LONGEST = 4                 # characters of a word looked for around the one the model wanted
SAME_WORD = 0.7             # share of a character's occurrences that must be in the longer word
NEVER_AT_THE_EDGE = set("的了是在和与就也都着又把被让不他她它我你这那")
SOURCE_AROUND, ENGLISH_AROUND = 12, 40
MOST = 50                   # words per chapter


@dataclass(frozen=True, slots=True)
class TermGuess:
    source: str             # the word, as far as the chapter shows it
    times: int
    context: str            # the Chinese around its first place
    english: str            # what the model wrote there
    original: str = ""      # the word as the site writes it, if that is in other characters


def _place(wanted: bytes, source: str, share: float) -> tuple[int, int] | None:
    """(position, length) in the source paragraph of what the model wanted to write. Of several places the one about as far
    into the paragraph as the English is."""
    word = "".join(c for c in wanted.decode("utf-8", errors="ignore") if IDEOGRAPH.match(c))
    if word:
        places = [i for i in range(len(source)) if source.startswith(word, i)]
    else:                   # a rare character comes in pieces; this is its first one
        places = [i for i, c in enumerate(source) if IDEOGRAPH.match(c) and c.encode("utf-8").startswith(wanted.strip())]
    return min(((i, len(word) or 1) for i in places), key=lambda p: abs(p[0] - share * len(source)), default=None)


def _whole_word(chapter: str, source: str, at: int, length: int) -> str:
    part = source[at:at + length]
    enough = max(2, SAME_WORD * chapter.count(part))
    best = (length, 0, part)
    for size in range(length + 1, LONGEST + 1):
        for start in range(max(0, at + length - size), at + 1):
            word = source[start:start + size]
            if len(word) < size or not all(IDEOGRAPH.match(c) for c in word) or {word[0], word[-1]} & NEVER_AT_THE_EDGE:
                continue
            count = chapter.count(word)
            if count >= enough:
                best = max(best, (size, count, word))
    return best[2]


def _around(text: str, at: int, size: int) -> str:
    """Whole words of one line of the answer."""
    start, end = text.rfind("\n", 0, at) + 1, text.find("\n", at)
    line = NUMBER_MARKER.sub("", text[start:end if end >= 0 else None])
    at = max(0, at - start - (len(text[start:end if end >= 0 else None]) - len(line)))
    left, right = max(0, at - size), min(len(line), at + size)
    while left and not line[left - 1].isspace():
        left -= 1
    while right < len(line) and not line[right].isspace():
        right += 1
    return line[left:right].strip()


def as_written(word: str, paragraphs: Iterable[tuple[str, str]]) -> str:
    """``paragraphs``: (as the site has it, in the model's characters). "" if the word is the same in both."""
    for original, text in paragraphs:
        at = text.find(word)
        if at >= 0 and len(original) == len(text) and original[at:at + len(word)] != word:
            return original[at:at + len(word)]
    return ""


class Guesses:
    """Collects those of one chapter."""

    def __init__(self, chapter: str, pinned: Sequence[Term]) -> None:
        self.chapter, self.pinned = chapter, pinned
        self.found: dict[str, TermGuess] = {}

    def add(self, answer: str, sources: Sequence[str], forced: Sequence[ForcedChoice]) -> None:
        """``sources``: the paragraphs the answer numbers from 1."""
        markers = list(NUMBER_MARKER.finditer(answer))
        for choice in forced:
            before = [m for m in markers if m.end() <= choice.at]
            number = int(before[-1].group(1)) if before else 0
            if not 1 <= number <= len(sources):
                continue
            source, start = sources[number - 1], before[-1].end()
            end = next((m.start() for m in markers if m.start() > choice.at), len(answer))
            place = _place(choice.wanted, source, (choice.at - start) / max(1, end - start))
            if place is None:
                continue
            at, length = place
            if any(source.startswith(t, i) for t, _ in self.pinned for i in range(max(0, at - len(t) + 1), at + length)):
                continue
            word = _whole_word(self.chapter, source, at, length)
            seen = self.found.get(word)
            self.found[word] = replace(seen, times=seen.times + 1) if seen else TermGuess(
                word, 1, source[max(0, at - SOURCE_AROUND):at + length + SOURCE_AROUND], _around(answer, choice.at, ENGLISH_AROUND))

    def most_frequent(self, paragraphs: Sequence[tuple[str, str]] = ()) -> list[TermGuess]:
        return [replace(g, original=as_written(g.source, paragraphs)) for g in sorted(self.found.values(), key=lambda g: -g.times)[:MOST]]
