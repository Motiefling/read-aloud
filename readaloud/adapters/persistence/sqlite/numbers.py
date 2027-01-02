"""The chapter numbers people see (``core.numbering``), from what is stored, and where such a number is in a book."""

from __future__ import annotations

import sqlite3

from ....core.numbering import Numbering, numbering as worked_out
from . import choices, skipped

_LIVE = "FROM sections s WHERE s.work_id = ? AND s.removed_at IS NULL"
# Work id -> (all its numbers and titles, as a hash; what is shown for them). Going through the titles of a whole library takes
# half a second, so an answer is kept until any of them changes. Nothing is stored, so nothing can get out of step.
_known: dict[str, tuple[int, Numbering]] = {}


def numbering(con: sqlite3.Connection, work_ids: list[str]) -> dict[str, Numbering]:
    """Every work asked for is in the answer, also one without chapters."""
    out = {}
    for work_id in work_ids:
        now = hash(con.execute("SELECT GROUP_CONCAT(n || ' ' || t, char(10)) FROM "
                               f"(SELECT s.number AS n, COALESCE(s.title, '') AS t {_LIVE} AND s.number IS NOT NULL ORDER BY s.ordinal)", (work_id,)).fetchone()[0])
        known = _known.get(work_id)
        if known is None or known[0] != now:
            known = now, worked_out([tuple(r) for r in con.execute(
                f"SELECT s.number, s.title {_LIVE} AND s.number IS NOT NULL ORDER BY s.ordinal", (work_id,))])
            _known[work_id] = known
        out[work_id] = known[1]
    return out


def place_of(con: sqlite3.Connection, work_id: str, n: int, *, with_skipped: bool, user_id: str | None = None) -> int:
    """How many chapters come before the first one that is shown as number ``n`` or later; for a number past the end, before
    the last one."""
    rest, args = choices.without(user_id)
    of = _LIVE + ("" if with_skipped else f" AND NOT {skipped.SKIPPED}") + rest
    total = con.execute(f"SELECT COUNT(*) {of}", (work_id, *args)).fetchone()[0]
    number = numbering(con, [work_id])[work_id].first_from(n)
    if number is None:
        return max(0, total - 1)
    before = con.execute(f"SELECT COUNT(*) {of} AND s.ordinal < (SELECT x.ordinal FROM sections x WHERE x.work_id = s.work_id "
                         "AND x.number = ? AND x.removed_at IS NULL)", (work_id, *args, number)).fetchone()[0]
    return min(before, max(0, total - 1))
