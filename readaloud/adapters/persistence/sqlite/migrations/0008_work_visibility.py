"""0008: the catalog model (DESIGN_LOG D12). Works get ``visibility`` ('catalog' or 'private')
and ``added_by`` (a user id).

Every existing work becomes 'catalog' (they all come from web sources), added by the main
listener: option ``works_added_by`` if given, else the user the import recorded as the owner
of the old shared tags (``compat_settings.tags_owner``: the user with the most activity). With
neither, ``added_by`` stays NULL and the report says so. Report key: ``visibility``.
"""

from __future__ import annotations


def apply(ctx) -> None:
    con = ctx.con
    con.execute("ALTER TABLE works ADD COLUMN visibility TEXT NOT NULL DEFAULT 'catalog' "
                "CHECK (visibility IN ('catalog', 'private'))")
    con.execute("ALTER TABLE works ADD COLUMN added_by TEXT REFERENCES users(id)")
    con.execute("CREATE INDEX idx_works_visibility ON works(visibility, added_by)")
    owner = ctx.options.get("works_added_by")
    source = "option works_added_by"
    if not owner:
        r = con.execute("SELECT value FROM compat_settings WHERE key = 'tags_owner'").fetchone()
        owner, source = (r[0], "the import's main listener (compat_settings.tags_owner)") if r else (None, None)
    if owner and not con.execute("SELECT 1 FROM users WHERE id = ?", (owner,)).fetchone():
        raise RuntimeError(f"0008: works_added_by names no existing user")
    n = con.execute("SELECT COUNT(*) FROM works").fetchone()[0]
    if owner:
        con.execute("UPDATE works SET added_by = ? WHERE added_by IS NULL", (owner,))
    ctx.report["visibility"] = {"works": n, "visibility": "catalog",
                                "added_by": source or "nobody (no owner known; added_by left empty)"}
