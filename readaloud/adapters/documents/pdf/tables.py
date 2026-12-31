"""Tables recognised by narrow cells standing side by side."""

from __future__ import annotations

import collections
import re
import statistics
from typing import Sequence

from .cells import Cell, cells_of, rows_of
from .columns import MIN_BAND_WIDTH
from .model import Frag

PROSE_CELL = 0.33          # of page width: a cell this wide is a line of prose


def find_tables(frags: Sequence[Frag], page_width: float) -> list[tuple]:
    """Find tables by the one thing every table has: cells side by side.

    Ruling cannot be relied on. One of these papers draws a full grid,
    another only three horizontal rules, and a scanned book none at all
    (its rules are in the page image). What they share is the text itself.

    Prose comes first: the page's column width is the width of its most common
    justified line, and a column starts wherever lines that wide keep
    starting. Each column holds one run of text per row. A row where some
    column holds two or more *narrow* runs side by side is a table row -- a
    label and its definition, a value and its sources. Requiring them to be
    narrow is what spares a pull-quote beside the main text, and requiring two
    of them in one column is what spares an ordinary two-column page.

    A table then grows up and down from those rows through the wrapped cell
    lines between them, stopping at a line that starts back on a column edge
    or after a gap. Only its cells are returned, so a prose column running
    beside a half-width table is never touched.

    Returns (rectangle, fragments) pairs.
    """
    rows = rows_of([f for f in frags if f.text.strip()])
    if len(rows) < 4:
        return []
    row_cells = [cells_of(r) for r in rows]

    # The page's column width: its most common justified line, both edges
    # agreeing. Not the widest -- an abstract can span both columns -- and
    # not a fixed share of the page, since narrow columns are still prose.
    # Nor anything narrower than a column could be: a table listing a
    # country on every row has "Finland" as its commonest line, and taking
    # that for the measure made every cell of the table look like prose.
    edges = collections.Counter(
        (round(c.x0 / 2), round(c.x1 / 2)) for cells in row_cells for c in cells
    )
    justified = [
        (n, (x1 - x0) * 2) for (x0, x1), n in edges.items()
        if n >= 5 and (x1 - x0) * 2 >= page_width * MIN_BAND_WIDTH
    ]
    measure = max(justified)[1] if justified else page_width * PROSE_CELL / 0.8
    wide = measure * 0.8

    starts = collections.Counter(
        round(c.x0) for cells in row_cells for c in cells if c.x1 - c.x0 >= wide
    )
    prose_x = sorted(x for x, n in starts.items() if n >= 3)
    column_x: list[float] = []
    for x in prose_x:
        if not column_x or x - column_x[-1] > measure * 0.5:
            column_x.append(x)        # indents sit just right of their edge

    def at_edge(c: Cell) -> bool:
        return any(abs(c.x0 - x) <= 4 for x in prose_x)

    # Where the columns' justified lines end. A table inset into a column
    # narrows the prose beside it, and those short lines share rows with the
    # table's cells. Too short to pass as prose by width, they were taken as
    # a column of cells, and nine lines of the paragraph went with the table.
    # But they are still set in body type and still justified to the column's
    # right edge, which no cell of a table has reason to be.
    sizes = [f.size for f in frags if f.text.strip()]
    body_size = statistics.median(sizes) if sizes else 10.0
    ends = collections.Counter(
        round(c.x1) for cells in row_cells for c in cells
        if c.x1 - c.x0 >= wide and at_edge(c)
    )
    prose_x1 = [x for x, n in ends.items() if n >= 3]

    def is_prose(c: Cell) -> bool:
        if c.x1 - c.x0 >= wide and at_edge(c):
            return True
        return (
            c.x1 - c.x0 >= measure * 0.4
            and any(abs(c.x1 - x) <= 1.5 for x in prose_x1)
            and all(abs(f.size - body_size) <= 0.3 for f in c.frags)
        )

    def slot(c: Cell) -> int:
        return sum(1 for x in column_x[1:] if c.x0 >= x - 4)

    def table_cells(cells: list[Cell]) -> list[Cell]:
        by_slot: dict[int, list[Cell]] = collections.defaultdict(list)
        for c in cells:
            if not is_prose(c):
                by_slot[slot(c)].append(c)
        out = []
        for members in by_slot.values():
            worded = [c for c in members if re.search(r"[A-Za-z]{4}", c.text)]
            if len(members) >= 2 and worded:
                out.extend(members)
        return out

    # How far a table may stretch between rows: a couple of lines' height.
    # Not the spacing of the rows themselves, which on a two-column page
    # interleave with the prose beside the table.
    reach = statistics.median(f.y1 - f.y0 for f in frags if f.text.strip()) * 2.5
    centre = [statistics.mean(f.cy for f in r) for r in rows]
    seeds = [table_cells(cells) for cells in row_cells]
    used = [False] * len(rows)
    tables: list[tuple] = []

    for start in range(len(rows)):
        if not seeds[start] or used[start]:
            continue
        x0 = min(c.x0 for c in seeds[start])
        x1 = max(c.x1 for c in seeds[start])
        taken = {start: seeds[start]}

        def grow(step: int) -> None:
            nonlocal x0, x1
            last = j = start
            while 0 <= j + step < len(rows):
                j += step
                if abs(centre[j] - centre[last]) > reach:
                    break
                overlapping = [c for c in row_cells[j] if c.x1 > x0 and c.x0 < x1]
                if not overlapping:
                    continue          # only the prose column beside the table
                if seeds[j]:
                    inside = [c for c in seeds[j] if c.x1 > x0 and c.x0 < x1]
                else:
                    # A wrapped line of a cell never starts on a column edge;
                    # a line that does is the prose resuming.
                    inside = [
                        c for c in overlapping if not is_prose(c) and not at_edge(c)
                    ]
                if not inside:
                    break
                taken[j] = inside
                x0 = min(x0, *(c.x0 for c in inside))
                x1 = max(x1, *(c.x1 for c in inside))
                last = j

        grow(1)
        grow(-1)
        for j in taken:
            used[j] = True
        # One row like that is a coincidence; a table repeats it.
        if sum(1 for j in taken if seeds[j]) < 2 or len(taken) < 3:
            continue
        members = [f for found in taken.values() for c in found for f in c.frags]
        rect = (
            min(f.x0 for f in members), min(f.y0 for f in members),
            max(f.x1 for f in members), max(f.y1 for f in members),
        )
        tables.append((rect, members))
    return tables
