"""The catalog's SQL (D12): the works a user may see, filtered and sorted."""

from __future__ import annotations

import json
import sqlite3

from ....base.models import Work
from . import rows
from .bookmarks import is_bookmark

_VISIBLE = "w.removed_at IS NULL AND (w.visibility = 'catalog' OR w.added_by = ?)"
_ORDER = {
    "title": "w.title COLLATE NOCASE",
    "newest": "w.created_at DESC, w.title COLLATE NOCASE",
    "oldest": "w.created_at, w.title COLLATE NOCASE",
    "played": "(SELECT p.updated_at FROM library_entries e JOIN progress p ON p.entry_id = e.id WHERE e.work_id = w.id "
              "AND e.user_id = ? AND e.removed_at IS NULL) DESC, w.title COLLATE NOCASE",      # never played: last
    "longest": "(SELECT COUNT(*) FROM sections s WHERE s.work_id = w.id AND s.removed_at IS NULL) DESC, w.title COLLATE NOCASE",
}


def find(con: sqlite3.Connection, user_id: str, *, text: str | None = None, kind: str | None = None,
         source: str | None = None, source_lang: str | None = None, in_library: bool | None = None,
         tags: list[str] | None = None, without: list[str] | None = None, sort: str = "title", offset: int = 0,
         limit: int = 100, hosts: list[str] | None = None) -> tuple[int, list[Work]]:
    """(total matching, one page). A work's tags are its catalog tags and the user's own: it has all of ``tags`` and none of ``without``.
    With ``hosts`` (of the sites that can be read) bookmarks are left out: they are links on somebody's shelf, not books."""
    where, args = [_VISIBLE], [user_id]
    if hosts is not None:
        sql, known = is_bookmark(hosts)
        where.append(f"NOT {sql}")
        args += known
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
    for wanted, has in ((tags, "= ?"), (without, "= 0")):
        if wanted:
            where.append("(SELECT COUNT(*) FROM json_each(?) x WHERE EXISTS (SELECT 1 FROM work_tags t WHERE t.work_id = w.id "
                         "AND t.tag = x.value) OR EXISTS (SELECT 1 FROM library_entries e JOIN entry_tags t ON t.entry_id = e.id "
                         f"WHERE e.work_id = w.id AND e.user_id = ? AND e.removed_at IS NULL AND t.tag = x.value)) {has}")
            args += [json.dumps(sorted(set(wanted))), user_id] + ([len(set(wanted))] if wanted is tags else [])
    sql = " FROM works w WHERE " + " AND ".join(where)
    total = con.execute("SELECT COUNT(*)" + sql, args).fetchone()[0]
    args += [user_id] * _ORDER[sort].count("?")
    page = [rows.work(r) for r in con.execute(
        f"SELECT w.*{sql} ORDER BY {_ORDER[sort]}, w.id LIMIT ? OFFSET ?", args + [limit, offset])]
    return total, page

