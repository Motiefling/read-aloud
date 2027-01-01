"""What ``core.numbering`` needs from a work: its first few chapters, and its last number."""

from __future__ import annotations

import sqlite3

from ....core.numbering import LOOK_AT, Numbering, later_start

# Both read the ends of the index on (work_id, number), so this is quick for a whole library.
_LIVE = "FROM sections WHERE work_id = ? AND removed_at IS NULL AND number IS NOT NULL"


def numbering(con: sqlite3.Connection, work_ids: list[str]) -> dict[str, Numbering]:
    """Every work asked for is in the answer, also one without chapters."""
    out = {}
    for work_id in work_ids:
        first = [tuple(r) for r in con.execute(f"SELECT number, title {_LIVE} ORDER BY number LIMIT ?", (work_id, LOOK_AT))]
        last = con.execute(f"SELECT MAX(number) {_LIVE}", (work_id,)).fetchone()[0]
        offset = later_start(first)
        out[work_id] = Numbering(offset, None if last is None else last + offset)
    return out
