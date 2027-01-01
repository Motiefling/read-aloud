"""0014: the glossary (DESIGN_LOG D53).

``term_guesses`` holds, per chapter, the words the model wanted to leave in Chinese and had to guess in English: candidates
for pinned terms. ``hidden_guesses`` remembers the ones somebody took off a book's list.

Pinned terms are translate-stage replacement rules, so they need no table. The first ones come from a listener's review of
2026-12-11. They are ordinary rules from here on: changed or deleted in the app, they stay that way.
"""

from __future__ import annotations

import uuid

FOR_EVERY_BOOK = {"元婴": "Nascent Soul", "梼杌": "Taowu"}
FOR_ONE_BOOK = {"34b448b7-61a8-4641-a5e5-d9f35cbaa351": {          # Reborn Urban Immortal Emperor
    "张逸风": "Zhang Yifeng", "张大师": "Master Zhang", "风大师": "Master Feng"}}
TRADITIONAL = {"元婴": "元嬰", "梼杌": "檮杌", "张逸风": "張逸風", "张大师": "張大師", "风大师": "風大師"}


def apply(ctx) -> None:
    con = ctx.con
    con.execute("CREATE TABLE term_guesses (section_id TEXT NOT NULL REFERENCES sections(id), source TEXT NOT NULL, "
                "times INTEGER NOT NULL, context TEXT NOT NULL, english TEXT NOT NULL, original TEXT NOT NULL, seen_at TEXT NOT NULL, "
                "PRIMARY KEY (section_id, source))")
    con.execute("CREATE TABLE hidden_guesses (work_id TEXT NOT NULL REFERENCES works(id), source TEXT NOT NULL, hidden_by TEXT, "
                "hidden_at TEXT NOT NULL, PRIMARY KEY (work_id, source))")
    added = 0
    books = [(None, FOR_EVERY_BOOK)]
    books += [(id, terms) for id, terms in FOR_ONE_BOOK.items()
              if con.execute("SELECT 1 FROM works WHERE id = ? AND removed_at IS NULL", (id,)).fetchone()]
    for work_id, terms in books:
        for chinese, english in terms.items():
            if con.execute("SELECT 1 FROM replacement_rules WHERE stage = 'translate' AND (work_id IS ? OR work_id IS NULL) AND find_text IN (?, ?)",
                           (work_id, chinese, TRADITIONAL[chinese])).fetchone():
                continue                  # somebody has chosen a translation already, for this book or for every book
            con.execute("INSERT INTO replacement_rules (id, stage, work_id, find_text, replace_text, created_at, updated_at) "
                        "VALUES (?, 'translate', ?, ?, ?, ?, ?)", (str(uuid.uuid5(uuid.NAMESPACE_URL, f"read-aloud/glossary/{work_id}/{chinese}")), work_id, chinese, english, ctx.now, ctx.now))
            added += 1
    ctx.report["glossary"] = {"first_terms": added}
