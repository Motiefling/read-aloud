"""The catalog's SQL (D12): the works a user may see, filtered and sorted, and their genres and tags."""

from __future__ import annotations

import json
import sqlite3
from collections import defaultdict

from ....base.models import Work
from . import rows

_VISIBLE = "w.removed_at IS NULL AND (w.visibility = 'catalog' OR w.added_by = ?)"
_ORDER = {
    "title": "w.title COLLATE NOCASE",
    "newest": "w.created_at DESC, w.title COLLATE NOCASE",
    "longest": "(SELECT COUNT(*) FROM sections s WHERE s.work_id = w.id AND s.removed_at IS NULL) DESC, w.title COLLATE NOCASE",
}


def find(con: sqlite3.Connection, user_id: str, *, text: str | None = None, kind: str | None = None,
         source: str | None = None, source_lang: str | None = None, in_library: bool | None = None,
         tag: str | None = None, genres: list[str] | None = None, sort: str = "title", offset: int = 0,
         limit: int = 100) -> tuple[int, list[Work]]:
    """(total matching, one page). ``tag``: works with this tag of the user's own, or with one of ``genres``."""
    where, args = [_VISIBLE], [user_id]
    if text:
        pattern = "%" + text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"
        where.append("(w.title LIKE ? ESCAPE '\\' OR w.original_title LIKE ? ESCAPE '\\' "
                     "OR w.author LIKE ? ESCAPE '\\')")
        args += [pattern] * 3
    if kind:
        where.append("w.kind = ?")
        args.append(kind)
    if source_lang:
        where.append("w.source_lang = ?")
        args.append(source_lang)
    if source:
        where.append("EXISTS (SELECT 1 FROM work_sources ws WHERE ws.work_id = w.id AND ws.source = ?)")
        args.append(source)
    if in_library is not None:
        where.append(("" if in_library else "NOT ") + "EXISTS (SELECT 1 FROM library_entries e WHERE "
                     "e.work_id = w.id AND e.user_id = ? AND e.removed_at IS NULL)")
        args.append(user_id)
    if tag:
        where.append("(EXISTS (SELECT 1 FROM library_entries e JOIN entry_tags t ON t.entry_id = e.id WHERE "
                     "e.work_id = w.id AND e.user_id = ? AND e.removed_at IS NULL AND t.tag = ?) "
                     "OR EXISTS (SELECT 1 FROM work_genres g JOIN json_each(?) x ON x.value = g.genre WHERE g.work_id = w.id))")
        args += [user_id, tag, json.dumps(genres or [])]
    sql = " FROM works w WHERE " + " AND ".join(where)
    total = con.execute("SELECT COUNT(*)" + sql, args).fetchone()[0]
    page = [rows.work(r) for r in con.execute(
        f"SELECT w.*{sql} ORDER BY {_ORDER[sort]}, w.id LIMIT ? OFFSET ?", args + [limit, offset])]
    return total, page


def genres(con: sqlite3.Connection, user_id: str) -> dict[str, list[str]]:
    """work id -> its genres as its site writes them, for the works the user may see."""
    out: dict[str, list[str]] = defaultdict(list)
    for work_id, genre in con.execute("SELECT g.work_id, g.genre FROM work_genres g JOIN works w ON w.id = g.work_id "
                                      f"WHERE {_VISIBLE} ORDER BY g.work_id, g.genre", (user_id,)):
        out[work_id].append(genre)
    return dict(out)
