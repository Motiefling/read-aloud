"""Load the old tables into memory (135k chapter rows fit comfortably)."""

from __future__ import annotations

import sqlite3
from collections import defaultdict
from dataclasses import dataclass, field

TABLES = ("novels", "chapters", "jobs", "playback_state", "novel_tags", "notes", "user_settings",
          "listened_chapters", "pre_translation_replacements", "post_translation_replacements")


@dataclass
class OldData:
    novels: list[dict]
    chapters: list[dict]
    jobs: list[dict]
    playback: list[dict]
    tags: list[dict]
    notes: list[dict]
    settings: list[dict]
    listened: list[dict]
    pre_rules: list[dict]
    post_rules: list[dict]
    extra_tables: dict[str, int] = field(default_factory=dict)   # e.g. term_dictionaries

    def counts(self) -> dict[str, int]:
        return {
            "novels": len(self.novels), "chapters": len(self.chapters), "jobs": len(self.jobs),
            "playback_state": len(self.playback), "novel_tags": len(self.tags), "notes": len(self.notes),
            "user_settings": len(self.settings), "listened_chapters": len(self.listened),
            "pre_translation_replacements": len(self.pre_rules),
            "post_translation_replacements": len(self.post_rules), **self.extra_tables,
        }

    def chapters_by_novel(self) -> dict[str, list[dict]]:
        out: dict[str, list[dict]] = defaultdict(list)
        for c in self.chapters:
            out[c["novel_id"]].append(c)
        for rows in out.values():
            rows.sort(key=lambda c: (c["chapter_number"], c["id"]))
        return out


def _rows(con: sqlite3.Connection, table: str, order: str) -> list[dict]:
    return [dict(r) for r in con.execute(f"SELECT * FROM legacy_{table} ORDER BY {order}")]


def read_legacy(con: sqlite3.Connection) -> OldData | None:
    names = {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
    if "legacy_novels" not in names:
        return None
    missing = [t for t in TABLES if f"legacy_{t}" not in names]
    if missing:
        raise RuntimeError(f"legacy tables missing: {missing}; run the old app's init_db on this DB first")
    cols = {r[1] for r in con.execute("PRAGMA table_info(legacy_chapters)")}
    for c in ("title_english", "pre_replacements_hash", "post_replacements_hash"):
        if c not in cols:
            raise RuntimeError(f"legacy_chapters lacks {c}; the import needs a DB init_db has upgraded")
    extra = {t[len("legacy_"):]: con.execute(f'SELECT COUNT(*) FROM "{t}"').fetchone()[0]
             for t in sorted(names) if t.startswith("legacy_") and t[len("legacy_"):] not in TABLES}
    return OldData(
        novels=_rows(con, "novels", "created_at, id"),
        chapters=_rows(con, "chapters", "novel_id, chapter_number, id"),
        jobs=_rows(con, "jobs", "rowid"),        # rowid: keeps the old order for equal times
        playback=_rows(con, "playback_state", "user_id, novel_id"),
        tags=_rows(con, "novel_tags", "novel_id, tag"),
        notes=_rows(con, "notes", "rowid"),   # rowid: keeps the old tie order for equal times
        settings=_rows(con, "user_settings", "user_id, key"),
        listened=_rows(con, "listened_chapters", "user_id, novel_id, chapter_number"),
        pre_rules=_rows(con, "pre_translation_replacements", "rowid"),
        post_rules=_rows(con, "post_translation_replacements", "rowid"),
        extra_tables=extra,
    )
