"""Golden-snapshot helpers: normalize volatile values, diff DB and file state.

A snapshot is one JSON file per test in ``snapshots/``. It holds every request
the test made (route template, identity, status, normalized body) followed by
what changed in the database and the data dir, and the side effects the app
tried to trigger (queue wake-ups, background scrapes).

Set ``CHAR_UPDATE=1`` to rewrite snapshots. A missing snapshot is written and
the test passes, so a new test records its first run.
"""

from __future__ import annotations

import difflib
import hashlib
import json
import os
import re
import sqlite3
from pathlib import Path

SNAPSHOT_DIR = Path(__file__).parent / "snapshots"

_UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
_TS = re.compile(r"\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}(?:\.\d+)?")


class Normalizer:
    """Replace generated UUIDs with <uuid-N> (by first appearance) and app-written
    timestamps with <now>. Seeded timestamps (year 2025) are kept."""

    def __init__(self) -> None:
        self._uuids: dict[str, str] = {}

    def text(self, s: str) -> str:
        def uuid_sub(m: re.Match) -> str:
            return self._uuids.setdefault(m.group(0), f"<uuid-{len(self._uuids) + 1}>")

        s = _UUID.sub(uuid_sub, s)
        return _TS.sub(lambda m: m.group(0) if m.group(0).startswith("2025-") else "<now>", s)

    def value(self, v):
        if isinstance(v, str):
            return self.text(v)
        if isinstance(v, dict):
            return {self.text(str(k)): self.value(x) for k, x in v.items()}
        if isinstance(v, (list, tuple)):
            return [self.value(x) for x in v]
        return v


# --------------- database state ---------------

def _pk_columns(con: sqlite3.Connection, table: str) -> list[str]:
    cols = con.execute(f"PRAGMA table_info({table})").fetchall()
    pk = sorted((c[5], c[1]) for c in cols if c[5] > 0)
    return [name for _, name in pk]


def dump_db(db_path: Path) -> dict[str, dict[str, dict]]:
    """{table: {row key: row dict}} for every table."""
    con = sqlite3.connect(db_path)
    con.row_factory = sqlite3.Row
    try:
        tables = [r[0] for r in con.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")]
        out: dict[str, dict[str, dict]] = {}
        for table in tables:
            pk = _pk_columns(con, table)
            rows = {}
            for row in con.execute(f"SELECT rowid AS _rowid, * FROM {table}"):
                d = dict(row)
                rowid = d.pop("_rowid")
                key = "|".join(str(d[c]) for c in pk) if pk else f"rowid={rowid}"
                rows[key] = d
            out[table] = rows
        return out
    finally:
        con.close()


def _is_now(v) -> bool:
    return isinstance(v, str) and bool(_TS.fullmatch(v)) and not v.startswith("2025-")


def _same(x, y) -> bool:
    """Equal, or both timestamps written by the app during the test (both "<now>")."""
    return x == y or (_is_now(x) and _is_now(y))


def _stable_order(key: str, row: dict) -> str:
    """Sort key that ignores generated UUIDs and times, so added rows keep a fixed order."""
    masked = _TS.sub("", _UUID.sub("", json.dumps(row, sort_keys=True, default=str)))
    return masked + "|" + _UUID.sub("", key)


def diff_db(before: dict, after: dict) -> dict:
    changes: dict[str, dict] = {}
    for table in sorted(set(before) | set(after)):
        b, a = before.get(table, {}), after.get(table, {})
        new_keys = sorted(set(a) - set(b), key=lambda k: _stable_order(k, a[k]))
        added = {k: a[k] for k in new_keys}
        removed = sorted(set(b) - set(a))
        changed = {}
        for k in sorted(set(a) & set(b)):
            cols = {c: [b[k].get(c), a[k].get(c)] for c in a[k]
                    if not _same(b[k].get(c), a[k].get(c))}
            if cols:
                changed[k] = cols
        entry = {name: val for name, val in
                 (("added", added), ("removed", removed), ("changed", changed)) if val}
        if entry:
            changes[table] = entry
    return changes


# --------------- data dir state ---------------

def dump_files(root: Path) -> dict[str, str]:
    out = {}
    for p in sorted(root.rglob("*")):
        if p.is_file() and p.suffix not in (".db", ".db-journal"):
            out[p.relative_to(root).as_posix()] = hashlib.sha1(p.read_bytes()).hexdigest()[:12]
    return out


def diff_files(before: dict, after: dict) -> dict:
    entry = {
        "added": sorted(set(after) - set(before)),
        "removed": sorted(set(before) - set(after)),
        "modified": sorted(k for k in set(before) & set(after) if before[k] != after[k]),
    }
    return {k: v for k, v in entry.items() if v}


# --------------- compare ---------------

def assert_snapshot(name: str, doc: dict) -> None:
    SNAPSHOT_DIR.mkdir(exist_ok=True)
    path = SNAPSHOT_DIR / f"{name}.json"
    text = json.dumps(doc, indent=2, ensure_ascii=False, sort_keys=False) + "\n"
    if os.environ.get("CHAR_UPDATE") == "1" or not path.exists():
        path.write_text(text, encoding="utf-8", newline="\n")
        return
    expected = path.read_text(encoding="utf-8")
    if expected != text:
        diff = "".join(difflib.unified_diff(
            expected.splitlines(True), text.splitlines(True),
            fromfile=f"snapshots/{name}.json (golden)", tofile="actual", n=2))
        raise AssertionError(
            f"Response differs from the golden snapshot (current behavior changed):\n"
            f"{diff[:6000]}")
