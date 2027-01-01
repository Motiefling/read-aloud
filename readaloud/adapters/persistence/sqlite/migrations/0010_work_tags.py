"""0010: catalog tags (DESIGN_LOG D47). A tag in ``work_tags`` is on the work itself, for everybody who can see it;
``entry_tags`` keeps each person's own.

In the first app everybody shared one set of tags, and the import (0002) put them on one user's library entries
(``compat_settings.tags_owner``). They go back to being shared: every tag word the first app had, wherever that user's
entries have it, books added since included. Words the user made up later stay their own, and so does every tag on a
private work. ``legacy_novel_tags`` is not touched.

The report (key ``work_tags``) counts what moved and what stayed.
"""

from __future__ import annotations


def apply(ctx) -> None:
    con = ctx.con
    con.execute("CREATE TABLE work_tags (work_id TEXT NOT NULL REFERENCES works(id), tag TEXT NOT NULL, PRIMARY KEY (work_id, tag))")
    moved = 0
    if con.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'legacy_novel_tags'").fetchone():
        shared = ("FROM entry_tags t JOIN library_entries e ON e.id = t.entry_id JOIN works w ON w.id = e.work_id "
                  "WHERE e.user_id = (SELECT value FROM compat_settings WHERE key = 'tags_owner') "
                  "AND w.visibility = 'catalog' AND t.tag IN (SELECT tag FROM legacy_novel_tags)")
        moved = con.execute(f"INSERT INTO work_tags (work_id, tag) SELECT e.work_id, t.tag {shared}").rowcount
        con.execute(f"DELETE FROM entry_tags WHERE (entry_id, tag) IN (SELECT t.entry_id, t.tag {shared})")
    ctx.report["work_tags"] = {"moved_to_the_catalog": moved,
                               "still_personal": con.execute("SELECT COUNT(*) FROM entry_tags").fetchone()[0]}
