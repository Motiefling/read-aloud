"""Insert a plan's rows, parents before children."""

from __future__ import annotations

import sqlite3

from .plan import Plan

ORDER = (
    "works", "work_sources", "voice_presets", "sections", "stage_records", "renders", "replacement_rules",
    "users", "library_entries", "entry_tags", "listened_sections", "progress", "notes", "user_settings",
    "queue_order", "jobs", "compat_work_state", "compat_jobs", "compat_settings",
)


def write_plan(con: sqlite3.Connection, plan: Plan, now: str) -> None:
    unknown = set(plan.rows) - set(ORDER)
    if unknown:
        raise RuntimeError(f"plan has rows for unknown tables: {sorted(unknown)}")
    for table in ORDER:
        rows = plan.rows.get(table, [])
        if not rows:
            continue
        cols = list(rows[0])
        con.executemany(
            f"INSERT INTO {table} ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))})",
            [tuple(r[c] for c in cols) for r in rows])
