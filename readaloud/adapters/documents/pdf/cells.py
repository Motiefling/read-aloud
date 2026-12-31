"""Rows and cells: runs of text on one baseline, cut at wide gaps."""

from __future__ import annotations

import statistics
from dataclasses import dataclass
from typing import Sequence

from .model import Frag


@dataclass
class Cell:
    frags: list[Frag]
    x0: float
    x1: float

    @property
    def text(self) -> str:
        return " ".join(f.text.strip() for f in self.frags)


def rows_of(frags: Sequence[Frag]) -> list[list[Frag]]:
    """Group fragments that share a baseline, across the whole page width."""
    rows: list[list[Frag]] = []
    ref = 0.0
    for f in sorted(frags, key=lambda f: f.cy):
        if rows and abs(f.cy - ref) <= max(2.0, f.size * 0.45):
            rows[-1].append(f)
            ref = statistics.mean(g.cy for g in rows[-1])
        else:
            rows.append([f])
            ref = f.cy
    return rows


def cells_of(row: Sequence[Frag]) -> list[Cell]:
    """Split a row wherever there is a gap much wider than a word space."""
    cells: list[Cell] = []
    for f in sorted(row, key=lambda f: f.x0):
        if cells and f.x0 - cells[-1].x1 < f.size * 1.0:
            cells[-1].frags.append(f)
            cells[-1].x1 = max(cells[-1].x1, f.x1)
        else:
            cells.append(Cell([f], f.x0, f.x1))
    return cells
