"""Skipped chapters (DESIGN_LOG D49): listed from the site, but never fetched and not asked for. Worked out from what is
stored, like every other status."""

from __future__ import annotations

import json
import sqlite3

from ....base.models import Section
from . import choices, rows

_FETCHED = ("(EXISTS (SELECT 1 FROM stage_records r WHERE r.section_id = s.id) "
            "OR EXISTS (SELECT 1 FROM renders r WHERE r.section_id = s.id))")
# About a section ``s``.
SKIPPED = (f"(s.source_ref IS NOT NULL AND NOT {_FETCHED} AND NOT EXISTS (SELECT 1 FROM jobs j WHERE j.section_id = s.id "
           "AND j.state IN ('pending', 'leased', 'failed')))")
_LIVE = "FROM sections s WHERE s.work_id = ? AND s.removed_at IS NULL"


def find(con: sqlite3.Connection, work_id: str, user_id: str | None = None) -> list[Section]:
    """``user_id``: without those this user removed."""
    rest, args = choices.without(user_id)
    return [rows.section(r) for r in con.execute(f"SELECT s.* {_LIVE} AND {SKIPPED}{rest} ORDER BY s.ordinal", (work_id, *args))]


def among(con: sqlite3.Connection, section_ids: str) -> set[str]:
    """``section_ids``: a JSON list."""
    return {r[0] for r in con.execute(f"SELECT s.id FROM json_each(?) x CROSS JOIN sections s ON s.id = x.value WHERE {SKIPPED}", (section_ids,))}


def before_the_start(con: sqlite3.Connection, work_id: str) -> int:
    """The ordinal before the first chapter that was fetched: 0, unless the work starts with listed ones."""
    first = con.execute(f"SELECT s.ordinal {_LIVE} AND (s.source_ref IS NULL OR {_FETCHED}) ORDER BY s.ordinal LIMIT 1", (work_id,)).fetchone()
    return first[0] - 1 if first else con.execute(f"SELECT COALESCE(MAX(s.ordinal), 0) {_LIVE}", (work_id,)).fetchone()[0]


def being_fetched(con: sqlite3.Connection, work_ids: list[str], without: tuple[str, list[str]] = ("", [])) -> dict[str, int]:
    """Per work, the chapters somebody asked for that aren't there yet. ``without``: ``choices.without``."""
    rest, args = without
    return dict(con.execute("SELECT s.work_id, COUNT(DISTINCT s.id) FROM jobs j JOIN sections s ON s.id = j.section_id "
                            "WHERE j.pool = 'acquire' AND j.state IN ('pending', 'leased') AND s.removed_at IS NULL "
                            f"AND s.work_id IN (SELECT value FROM json_each(?)){rest} GROUP BY 1", (json.dumps(work_ids), *args)))
