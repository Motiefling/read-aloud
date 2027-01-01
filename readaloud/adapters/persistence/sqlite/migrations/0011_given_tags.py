"""0011: catalog tags that books get by themselves (DESIGN_LOG D48).

``given_tags`` remembers which ones a work was given, so that a tag somebody takes off isn't put back. The books that are
there get the tag for their kind now: what the server gives a new book. Genres come from the sites, after the start.
"""

from __future__ import annotations

KINDS = {"web_serial": "light novel", "upload_epub": "epub", "upload_mobi": "mobi", "upload_pdf": "pdf"}
MAX_TAGS = 20


def apply(ctx) -> None:
    con = ctx.con
    con.execute("CREATE TABLE given_tags (work_id TEXT NOT NULL REFERENCES works(id), tag TEXT NOT NULL, PRIMARY KEY (work_id, tag))")
    counts = {}
    for kind, tag in KINDS.items():
        con.execute("INSERT OR IGNORE INTO work_tags (work_id, tag) SELECT w.id, ? FROM works w WHERE w.kind = ? AND w.removed_at IS NULL "
                    "AND (SELECT COUNT(*) FROM work_tags t WHERE t.work_id = w.id) < ?", (tag, kind, MAX_TAGS))
        counts[tag] = con.execute("INSERT INTO given_tags (work_id, tag) SELECT id, ? FROM works WHERE kind = ? AND removed_at IS NULL",
                                  (tag, kind)).rowcount
    ctx.report["given_tags"] = counts
