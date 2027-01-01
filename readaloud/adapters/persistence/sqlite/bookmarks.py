"""Which works are bookmarks (DESIGN_LOG D46). Worked out from what is stored, like every other status."""

from __future__ import annotations

import json
import sqlite3

from ....core.ports.works import Bookmark


def is_bookmark(hosts: list[str]) -> tuple[str, list]:
    """(SQL about a work ``w``, its arguments). ``hosts``: those of the sites that can be read; empty: not known.

    A web work without chapters that nobody is fetching, if its site can't be read or was never asked for it (the site
    may have been added since). What a readable site was asked for and didn't give is no bookmark."""
    reasons, args = ["NOT EXISTS (SELECT 1 FROM acquire_requests a WHERE a.work_id = w.id)"], []
    if hosts:
        reasons.append("NOT EXISTS (SELECT 1 FROM work_sources ws JOIN json_each(?) x ON x.value = ws.source WHERE ws.work_id = w.id)")
        args.append(json.dumps(hosts))
    return ("(w.kind = 'web_serial' AND w.acquire_state = 'failed' AND NOT EXISTS (SELECT 1 FROM sections s "
            f"WHERE s.work_id = w.id AND s.removed_at IS NULL) AND ({' OR '.join(reasons)}))"), args


def find(con: sqlite3.Connection, hosts: list[str], work_id: str | None = None) -> dict[str, Bookmark]:
    sql, args = is_bookmark(hosts)
    return {r["id"]: Bookmark(r["source"], r["url"], r["source"] in hosts) for r in con.execute(
        "SELECT w.id, ws.source, COALESCE(ws.added_url, ws.identity) AS url FROM works w JOIN work_sources ws ON ws.work_id = w.id "
        f"WHERE w.removed_at IS NULL AND (? IS NULL OR w.id = ?) AND {sql} ORDER BY ws.rowid DESC", (work_id, work_id, *args))}
