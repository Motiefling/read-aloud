"""The number people know a chapter by (DESIGN_LOG D54, D55): the one its own title says. Chapters are stored under the number
they arrived as, so a notice, a chapter cut in two or a later start pushes the stored numbers away from the titles. Notes
and read marks go by the stored number, which never changes; this only decides what is shown."""

from __future__ import annotations

import re
from dataclasses import dataclass, field

from . import titles

_ENGLISH = re.compile(r"\s*chapter\s+(\d{1,5})\b", re.IGNORECASE)
_BLANK = {"", "untitled"}
NEAR = 10           # how far a number may be ahead of the one before it without others to confirm it
SMALL = 5           # a step back up to this is the author's own miscount, and shown as it is
LOST = 15           # from this step back on, numbers may have lost a part ("10" for 1110), or be a slip that was copied on,
RETURN = 40         # if so many chapters later at most they go on as if nothing had happened
AHEAD = 6           # how many numbers after a surprising one are asked to confirm it
SHARE = 0.5         # of the chapters with a title that must say a number; else the titles aren't what counts them


@dataclass(frozen=True, slots=True)
class Shown:
    number: int                      # of a chapter without one: that of the chapter before it, 0 before the first
    own: bool = True                 # False: a notice, a prologue, an afterword


@dataclass(frozen=True, slots=True)
class Numbering:
    by_number: dict[int, Shown] = field(default_factory=dict)        # stored number -> shown, in reading order
    last: int | None = None          # shown for the last chapter

    def shown(self, number: int | None) -> Shown | None:
        return self.by_number.get(number)

    def out(self, number: int | None) -> dict:
        """For an answer of the API."""
        x = self.shown(number)
        return {"shown_number": x.number if x else None, "numbered": x is not None and x.own}

    def first_from(self, n: int) -> int | None:
        """The stored number of the first chapter that is number ``n`` or later."""
        return next((number for number, x in self.by_number.items() if x.own and x.number >= n), None)


def said(title: str | None) -> int | None:
    number = titles.split(title or "")[0]
    if number is None and (m := _ENGLISH.match(title or "")):
        number = int(m[1])
    return number


def numbering(chapters: list[tuple[int, str | None]]) -> Numbering:
    """From (stored number, title) of a book's chapters in reading order."""
    if not chapters:
        return Numbering()
    blank = [(title or "").strip().lower() in _BLANK for _, title in chapters]
    own = [said(title) for _, title in chapters]
    if sum(n is not None for n in own) < max(1, SHARE * blank.count(False)):
        shown = [Shown(number) for number, _ in chapters]
    else:
        shown = _fill(_settle(_without_slips(own)), blank)
    return Numbering({number: x for (number, _), x in zip(chapters, shown)}, shown[-1].number)


def _without_slips(own: list[int | None]) -> list[int | None]:
    """Without the numbers that are wrong by themselves: 113, 1140, 115."""
    at = [i for i, n in enumerate(own) if n is not None]
    out = list(own)
    for before, i, after in zip(at, at[1:], at[2:]):
        low, high = own[before], own[after]
        if low <= high <= low + 3 and not low <= own[i] <= high:
            out[i] = None
    return out


def _settle(own: list[int | None]) -> list[int | None]:
    """Counts on where a new volume begins at 1 again, and drops numbers that nothing after them confirms, or that lost a
    part: 1109, 10, 11, 12, 1113."""
    out: list[int | None] = [None] * len(own)
    at = [i for i, n in enumerate(own) if n is not None]
    base, before, taken = 0, None, []          # what earlier volumes add; the number and the places taken last
    wrong_until = 0
    for k, i in enumerate(at):
        n = own[i]
        if i < wrong_until:
            continue
        again = before is not None and n <= 1 < before - base
        if again or before is not None and not before - SMALL <= base + n <= before + NEAR + (i - taken[-1]):
            after = [own[j] for j in at[k + 1:k + 1 + AHEAD]]
            if sum(n <= x <= n + AHEAD + NEAR for x in after) * 3 < max(3, len(after)) * 2:
                continue
            if base + n <= before - LOST and (place := _returns(own, at[k + 1:], taken[-1], before - base)):
                wrong_until = place
                continue
            if n <= 3 and len(taken) <= 2:     # the newest chapter was listed first
                for j in taken:
                    out[j] = None
                base, taken = 0, []
            elif n <= 3:
                base, taken = before, []
        before = out[i] = base + n
        taken.append(i)
    return out


def _returns(own: list[int | None], later: list[int], place: int, number: int) -> int | None:
    """Where the numbers go on further down as if they had been counted all the way from this one."""
    there = [j for j in later if j - place <= RETURN and abs(own[j] - number - (j - place)) <= 3]
    return there[0] if len(there) >= 3 else None


def _fill(own: list[int | None], blank: list[bool]) -> list[Shown]:
    """Chapters between two numbers get the ones that are missing there, if there are (nearly) enough. Otherwise one with words
    but no number is a notice, and only those without any title count. So it is at the end, where it can be an afterword."""
    out: list[Shown] = []
    before, i = None, 0
    while i < len(own):
        if own[i] is not None:
            before = own[i]
            out.append(Shown(before))
            i += 1
            continue
        end = next((j for j in range(i, len(own)) if own[j] is not None), None)
        run = range(i, len(own) if end is None else end)
        if before is None:                     # the book begins with them
            first = own[end] - len(run)
            counts = first == 1 or first > 1 and all(blank[j] for j in run)
            before, room = (first - 1, len(run)) if counts else (0, 0)
        else:
            room = len(run) if end is None else max(0, own[end] - before - 1)
            counts = end is not None and len(run) - room <= len(run) // 10
        for j in run:
            if room and (counts or blank[j]):
                before, room = before + 1, room - 1
                out.append(Shown(before))
            else:
                out.append(Shown(before, False))
        i = run.stop
    return out
