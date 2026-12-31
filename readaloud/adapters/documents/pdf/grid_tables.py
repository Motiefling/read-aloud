"""Tables whose cells are sentences: recognised by a column of labels, or by the rules drawn under the rows."""

from __future__ import annotations

import collections
import statistics
from typing import Sequence

import pymupdf

from .cells import Cell, cells_of, rows_of
from .model import Frag


def find_grid_tables(frags: Sequence[Frag]) -> list[tuple]:
    """Find a table whose cells are sentences, by its column of row labels.

    find_tables looks for narrow runs side by side, and a table like "Core
    Values | what the ALA says | what that means for computing" has none: each
    of its text columns is a paragraph per row, wide and ragged enough to pass
    for an ordinary two-column page. Read that way, a row's two versions of the
    same statement are interleaved line by line.

    What gives it away is the left-hand column. Every row of the table starts
    with a short label -- "Access", "The Public / Good" -- level with the first
    line of a cell in each text column to its right, and that column holds
    nothing but labels. Body text has nothing like it: the left column of a
    two-column page holds full lines, and a side-note sits beside one column,
    not two.

    The table runs from its header rows to the last row that still starts on
    one of its columns, so the folio below it and prose resuming at the margin
    are left alone. Returns (rectangle, fragments) pairs, like find_tables.
    """
    texts = [f for f in frags if f.text.strip()]
    rows = rows_of(texts)
    if len(rows) < 6:
        return []
    row_cells = [cells_of(r) for r in rows]

    # Column starts. A scan drifts a few points across the page, so starts
    # are clustered rather than matched exactly.
    xs = sorted(c.x0 for cells in row_cells for c in cells)
    clusters: list[list[float]] = []
    for x in xs:
        if clusters and x - clusters[-1][-1] <= 6:
            clusters[-1].append(x)
        else:
            clusters.append([x])
    bands = [(cl[0], cl[-1]) for cl in clusters if len(cl) >= 3]
    if len(bands) < 3:
        return []

    def band_of(c: Cell) -> int | None:
        for i, (lo, hi) in enumerate(bands):
            if lo - 3 <= c.x0 <= hi + 3:
                return i
        return None

    def is_label(c: Cell) -> bool:
        return (
            band_of(c) == 0 and len(c.text.split()) <= 3
            and c.x1 < bands[1][0] - 3
        )

    def fits(cells: list[Cell]) -> bool:
        """Every cell starts on a column, and any label is a label."""
        return all(
            band_of(c) is not None and (band_of(c) != 0 or is_label(c))
            for c in cells
        )

    label_rows = []
    for i, cells in enumerate(row_cells):
        if not is_label(cells[0]):
            continue
        beside = {band_of(c) for c in cells[1:]} - {None, 0}
        if len(beside) >= 2:
            label_rows.append(i)
    # A label set over two lines ("The Public" / "Good") is one row.
    starts = [
        i for k, i in enumerate(label_rows) if k == 0 or i != label_rows[k - 1] + 1
    ]
    if len(starts) < 3:
        return []

    # Each column of the table starts a fresh cell at every label: the cell
    # above has ended, so there is extra space, or an empty line, before the
    # next one. A prose column running beside a half-width table carries on
    # at its usual spacing, and taking it for part of the table is what lost
    # a whole column of one article. Any such column leaves this page to
    # find_tables, which takes only the cells.
    centres: dict[int, list[tuple]] = collections.defaultdict(list)
    for i, cells in enumerate(row_cells):
        for c in cells:
            b = band_of(c)
            if b:
                centres[b].append((i, statistics.mean(f.cy for f in c.frags)))
    for b, points in centres.items():
        if len(points) < 3:
            continue
        pitch = statistics.median(
            y2 - y1 for (_, y1), (_, y2) in zip(points, points[1:])
        )
        checked = broken = 0
        for s in starts[1:]:
            here = [y for i, y in points if i == s]
            above = [y for i, y in points if i < s]
            if here and above:
                checked += 1
                broken += here[0] - above[-1] >= pitch * 1.3
        if checked >= 2 and broken < checked * 0.8:
            return []

    first, last = label_rows[0], label_rows[-1]
    if not all(fits(row_cells[i]) for i in range(first, last + 1)
               if band_of(row_cells[i][0]) == 0):
        return []

    reach = statistics.median(f.y1 - f.y0 for f in texts) * 2.5
    centre = [statistics.mean(f.cy for f in r) for r in rows]
    while (
        last + 1 < len(rows) and centre[last + 1] - centre[last] <= reach
        and fits(row_cells[last + 1])
    ):
        last += 1
    while (
        first > 0 and centre[first] - centre[first - 1] <= reach
        and fits(row_cells[first - 1])
    ):
        first -= 1

    members = [
        f for i in range(first, last + 1) for f in rows[i]
        if f.x0 >= bands[0][0] - 3
    ]
    rect = (
        min(f.x0 for f in members), min(f.y0 for f in members),
        max(f.x1 for f in members), max(f.y1 for f in members),
    )
    return [(rect, members)]


def find_ruled_tables(page: pymupdf.Page, frags: Sequence[Frag]) -> list[tuple]:
    """Find a table ruled row by row, one rule per column.

    The text cannot always give a table away. One of these papers lists 84
    documents as title, issuer and country: the titles run to two thirds of
    the page and wrap raggedly, so the title column passes for prose and the
    issuers beside it for a second column, and find_tables leaves the lot.

    Its rules give it away instead. Each column has a rule under every row,
    drawn separately, so a stack of rules of one width stands beside another
    stack, end to end, at the same heights. Prose is never drawn like that;
    a footnote separator is one rule, and a decorative block of lines is a
    single stack with nothing beside it.

    The table reaches up to the rule across its top -- the header row sits
    between that and the first stacked rule -- and down to a closing rule, if
    there is one. The caption is outside both, and is left to captions.
    Returns (rectangle, fragments) pairs, like find_tables.
    """
    try:
        drawings = page.get_drawings()
    except Exception:
        return []
    rules = []
    for d in drawings:
        r = d.get("rect")
        if r is not None and r.height <= 1.5 and r.width >= 30:
            rules.append((r.x0, r.x1, (r.y0 + r.y1) / 2))
    stacks: dict[tuple, list[float]] = collections.defaultdict(list)
    for x0, x1, y in rules:
        stacks[(round(x0), round(x1))].append(y)
    stacks = {k: sorted(v) for k, v in stacks.items() if len(v) >= 4}

    def shared(a: list[float], b: list[float]) -> int:
        return sum(1 for y in a if any(abs(y - z) <= 1.5 for z in b))

    # Stacks joined end to end at the same heights are columns of one table.
    keys = sorted(stacks)
    parent = {k: k for k in keys}

    def root(k: tuple) -> tuple:
        while parent[k] != k:
            k = parent[k]
        return k

    for i, a in enumerate(keys):
        for b in keys[i + 1:]:
            if abs(a[1] - b[0]) <= 3 and shared(stacks[a], stacks[b]) >= 3:
                parent[root(b)] = root(a)
    groups: dict[tuple, list[tuple]] = collections.defaultdict(list)
    for k in keys:
        groups[root(k)].append(k)

    tables: list[tuple] = []
    for members in groups.values():
        if len(members) < 2:
            continue
        x0 = min(k[0] for k in members)
        x1 = max(k[1] for k in members)
        ys = sorted(y for k in members for y in stacks[k])
        top, bottom = ys[0], ys[-1]
        steps = [b - a for a, b in zip(ys, ys[1:]) if b - a > 1.5]
        pitch = statistics.median(steps) if steps else 12.0
        across = [
            y for rx0, rx1, y in rules
            if rx0 <= x0 + 3 and rx1 >= x1 - 3
        ]
        above = [y for y in across if top - pitch * 3 <= y < top - 1.5]
        below = [y for y in across if bottom + 1.5 < y <= bottom + pitch * 3]
        if above:
            top = max(above)
        within = [f for f in frags if x0 - 1 <= f.cx <= x1 + 1]
        if below:
            bottom = min(below)
        else:
            # Rules between rows leave the last row hanging under the last
            # rule. It starts within a row's height of it, and its wrapped
            # lines follow closely; the prose below the table stands clear.
            row = [f for f in within if bottom < f.y0 < bottom + pitch]
            while row:
                end = max(f.y1 for f in row)
                more = [
                    f for f in within if f not in row
                    and end - f.size <= f.y0 <= end + f.size * 0.6
                ]
                if not more:
                    bottom = end
                    break
                row.extend(more)
        rect = (x0, top, x1, bottom)
        inside = [f for f in within if top <= f.cy <= bottom]
        if inside:
            tables.append((rect, inside))
    return tables
