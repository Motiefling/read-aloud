"""The number people know a chapter by (DESIGN_LOG D54). Chapters are numbered in the order they arrive, so in a book that
was added from chapter 426 the first one is number 1. Notes and read marks go by that number, so it stays, and what is
shown is moved on to where the book's own titles begin."""

from __future__ import annotations

from dataclasses import dataclass

from . import titles

LOOK_AT = 5         # chapters at the start of a book


@dataclass(frozen=True, slots=True)
class Numbering:
    offset: int = 0                  # what to add to a stored number
    last: int | None = None          # the number shown for the last chapter

    def shown(self, number: int | None) -> int | None:
        return None if number is None else number + self.offset


def later_start(first: list[tuple[int | None, str | None]]) -> int:
    """How far the titles are ahead of the numbers, from (number, title) of the first few chapters. 0 if no title says a
    number, or if one says a smaller number than the one before: then the first is a notice, or the newest chapter."""
    said = [(number, n) for number, title in first if number is not None and (n := titles.split(title or "")[0]) is not None]
    if not said or any(later < said[0][1] for _, later in said[1:]):
        return 0
    return max(0, said[0][1] - said[0][0])
