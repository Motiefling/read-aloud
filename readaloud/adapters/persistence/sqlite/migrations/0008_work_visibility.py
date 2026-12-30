"""0008: the catalog model (DESIGN_LOG D12). Works get ``visibility`` ('catalog' or 'private')
and ``added_by`` (a user id).

Every existing work becomes 'catalog' (they all come from web sources), added by the catalog
owner: option ``catalog_owner`` (a login; the migrate CLI's ``--catalog-owner``) when given, else
a guess: the user the import recorded as the owner of the old shared tags
(``compat_settings.tags_owner``, the user with the most activity). A given owner must be an
existing user. With neither, ``added_by`` stays NULL.

The report (key ``visibility``) names the chosen user, how it was chosen and how many works it
was applied to, so the cutover can check it before continuing (CUTOVER.md step 4).
"""

from __future__ import annotations


def apply(ctx) -> None:
    con = ctx.con
    con.execute("ALTER TABLE works ADD COLUMN visibility TEXT NOT NULL DEFAULT 'catalog' "
                "CHECK (visibility IN ('catalog', 'private'))")
    con.execute("ALTER TABLE works ADD COLUMN added_by TEXT REFERENCES users(id)")
    con.execute("CREATE INDEX idx_works_visibility ON works(visibility, added_by)")
    owner = ctx.options.get("catalog_owner")
    chosen_by = "given (catalog_owner)"
    if owner:
        if not con.execute("SELECT 1 FROM users WHERE id = ?", (owner,)).fetchone():
            raise RuntimeError(f"0008: catalog owner {owner!r} is not a user in this database")
    else:
        r = con.execute("SELECT value FROM compat_settings WHERE key = 'tags_owner'").fetchone()
        owner, chosen_by = (r[0], "guessed: the most active user (compat_settings.tags_owner)") if r else (None, None)
    works = con.execute("SELECT COUNT(*) FROM works").fetchone()[0]
    applied = con.execute("UPDATE works SET added_by = ? WHERE added_by IS NULL", (owner,)).rowcount if owner else 0
    ctx.report["visibility"] = {"works": works, "visibility": "catalog", "owner": owner,
                                "chosen_by": chosen_by or "nobody: no owner given or recorded; added_by left empty",
                                "applied_to": applied}
