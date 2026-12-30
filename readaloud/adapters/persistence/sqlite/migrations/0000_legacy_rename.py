"""0000: rename the old app's tables to ``legacy_*`` (decision 2: same file, old tables kept).

Runs first because the new schema reuses three of the old names (``notes``,
``user_settings``, ``jobs``). A no-op on a fresh database. The import migration reads from
the ``legacy_*`` tables; they stay for rollback until cutover is signed off. SQLite updates
the old tables' foreign keys to follow the rename. The old app must never start on a
migrated database: its ``init_db`` would recreate empty old tables beside the new ones.
"""

from __future__ import annotations

OLD_TABLES = (
    "novels", "chapters", "jobs", "playback_state", "novel_tags", "notes", "user_settings",
    "listened_chapters", "pre_translation_replacements", "post_translation_replacements",
    "term_dictionaries",
)


def apply(ctx) -> None:
    existing = {r[0] for r in ctx.con.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
    renamed = []
    for name in OLD_TABLES:
        if name in existing:
            if f"legacy_{name}" in existing:
                raise RuntimeError(f"both {name} and legacy_{name} exist; refusing to guess")
            ctx.con.execute(f'ALTER TABLE "{name}" RENAME TO "legacy_{name}"')
            renamed.append(name)
    ctx.report["legacy_renamed"] = renamed
