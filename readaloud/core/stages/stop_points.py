"""Stop points: a paragraph that starts with one of these texts ends what is translated of a chapter, because what follows
is a note from the author (DESIGN_LOG D50). The stored source keeps everything.

The same marks are used elsewhere: in 8,885 chapters, 95 of 108 lines of dashes stood near the top, as a divider. So a stop
point only counts in the last part of a chapter."""

from __future__ import annotations

import unicodedata
from dataclasses import dataclass
from typing import Sequence

LEFT_OUT = "left_out"               # in a document's meta: {"from": the first block left out, "stop": the text that matched}
MIN_CHARS = 2                       # a single character would end chapters at ordinary paragraphs


def plain(text: str) -> str:
    """Full-width and capital letters count as the usual ones, and the indent doesn't: "　ＰＳ：" is "ps:"."""
    return unicodedata.normalize("NFKC", text).strip().casefold()


@dataclass(frozen=True, slots=True)
class StopPoints:
    texts: tuple[str, ...] = ()
    after: float = 0.5              # the share of the chapter's text that has to come before one

    def first(self, paragraphs: Sequence[str]) -> tuple[int, str] | None:
        """(where to stop, the stop point's text)"""
        wanted = [(t, plain(t)) for t in self.texts if plain(t)]
        total, before = sum(map(len, paragraphs)), 0
        for i, p in enumerate(paragraphs):
            if before >= total * self.after:
                line = plain(p)
                for text, start in wanted:
                    if line.startswith(start):
                        return i, text
            before += len(p)
        return None
