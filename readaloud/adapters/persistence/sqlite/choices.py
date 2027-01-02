"""Chapters somebody took out of their own copy of a book (DESIGN_LOG D56), as conditions about a section ``s``. Nothing else
is stored about them, so putting one back, or another listener, is enough for it to be made after all.

Neither subquery depends on the row it is asked for, so SQLite works each out once per statement."""

from __future__ import annotations

import sqlite3

# Takes the user's id.
MINE = ("s.id IN (SELECT c.section_id FROM library_entries e CROSS JOIN section_choices c ON c.entry_id = e.id "
        "WHERE e.user_id = ? AND c.removed)")
# By everybody who has the work on their shelf: nothing needs to be made of it.
UNWANTED = ("s.id IN (SELECT c.section_id FROM section_choices c JOIN library_entries e ON e.id = c.entry_id "
            "WHERE c.removed AND e.removed_at IS NULL GROUP BY c.section_id, e.work_id HAVING COUNT(*) = "
            "(SELECT COUNT(*) FROM library_entries x WHERE x.work_id = e.work_id AND x.removed_at IS NULL))")


def without(user_id: str | None = None, *, unwanted: bool = False) -> tuple[str, list[str]]:
    """The rest of a WHERE clause, and its arguments: leaves out what this user removed, or what nobody wants."""
    return ((f" AND NOT {UNWANTED}" if unwanted else "") + (f" AND NOT {MINE}" if user_id else ""), [user_id] if user_id else [])


def find(con: sqlite3.Connection, user_id: str, work_id: str) -> dict[str, bool]:
    """Section id -> removed, for those the user has decided about."""
    return {r[0]: bool(r[1]) for r in con.execute(
        "SELECT c.section_id, c.removed FROM library_entries e CROSS JOIN section_choices c ON c.entry_id = e.id "
        "WHERE e.user_id = ? AND e.work_id = ?", (user_id, work_id))}


def save(con: sqlite3.Connection, entry_id: str, section_ids: list[str], removed: bool, now: str) -> None:
    con.executemany("INSERT INTO section_choices (entry_id, section_id, removed, updated_at) VALUES (?, ?, ?, ?) "
                    "ON CONFLICT(entry_id, section_id) DO UPDATE SET removed = excluded.removed, updated_at = excluded.updated_at",
                    [(entry_id, x, int(removed), now) for x in section_ids])
