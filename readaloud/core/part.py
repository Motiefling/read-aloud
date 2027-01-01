"""Only a part of a file: the pages or chapters somebody asks for when adding it. The rest never becomes chapters, so
nothing of it is translated or narrated. The way of writing it ("47-90, 120") is that of Port's PDF Reader."""

from __future__ import annotations

import re
from dataclasses import dataclass

from .ports.document import DocumentError

_SPAN = re.compile(r"(\d*)\s*(?:-|–|—|to)\s*(\d*)", re.IGNORECASE)


@dataclass(frozen=True, slots=True)
class Part:
    unit: str                        # "page" | "chapter"
    numbers: tuple[int, ...]         # from 1, in the order of the book

    @property
    def name(self) -> str:
        """"pages 47–90 and 120": for the title, and to tell this part of a file from another."""
        runs: list[list[int]] = []
        for n in self.numbers:
            if runs and n == runs[-1][1] + 1:
                runs[-1][1] = n
            else:
                runs.append([n, n])
        said = [str(a) if a == b else f"{a}–{b}" for a, b in runs]
        unit = self.unit if len(self.numbers) == 1 else f"{self.unit}s"
        return f"{unit} {' and '.join(filter(None, [', '.join(said[:-1]), said[-1]]))}"


def part_of(unit: str, text: str, count: int, whole: str = "file") -> Part | None:
    """None: all of it. Raises ``DocumentError`` if the text can't be understood or selects nothing."""
    text = text.strip()
    if not text or text.lower() in ("all", "*"):
        return None
    chosen: set[int] = set()
    for piece in filter(None, map(str.strip, re.split(r"[,;]", text))):
        span = _SPAN.fullmatch(piece)
        if span and (span[1] or span[2]):
            first, last = int(span[1] or 1), int(span[2] or count)
            if span[1] and span[2] and first > last:        # "55-47"; but "9999-" is out of range
                first, last = last, first
        elif piece.isascii() and piece.isdigit():
            first = last = int(piece)
        else:
            raise DocumentError(f"“{piece[:40]}” isn’t clear. Write {unit}s like 47-55, 47- or 12, 40-44.")
        chosen.update(range(max(1, first), min(count, last) + 1))
    if not chosen:
        raise DocumentError(f"There is nothing in that range: this {whole} has {count} {unit}{'' if count == 1 else 's'}.")
    return None if len(chosen) == count else Part(unit, tuple(sorted(chosen)))
