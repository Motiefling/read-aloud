"""Opening the database. Every connection enforces foreign keys and returns rows as
``sqlite3.Row``. Only the server constructs these (invariant: only the server writes).

``SqliteTuning`` sets the page cache and memory-mapped I/O per connection. Each session opens
its own connection, so without mmap every request starts with a cold 2 MB cache; with mmap
the OS page cache is shared across connections (status queries 2.5-3x faster, DESIGN_LOG D6).
Keep ``mmap_mb`` at 0 if the database file is on a network drive.
"""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class SqliteTuning:
    cache_mb: int = 0      # 0 = SQLite's default (~2 MB)
    mmap_mb: int = 0       # 0 = off


def connect(path: Path | str, tuning: SqliteTuning | None = None) -> sqlite3.Connection:
    con = sqlite3.connect(str(path), isolation_level=None, check_same_thread=False, timeout=30)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA foreign_keys = ON")
    if tuning is not None:
        if tuning.cache_mb > 0:
            con.execute(f"PRAGMA cache_size = {-int(tuning.cache_mb) * 1024}")
        if tuning.mmap_mb > 0:
            con.execute(f"PRAGMA mmap_size = {int(tuning.mmap_mb) * 1024 * 1024}")
    return con


def split_statements(script: str) -> list[str]:
    """Split a SQL script into statements, so it can run inside one transaction
    (``executescript`` would commit first)."""
    out, buf = [], ""
    for line in script.splitlines(keepends=True):
        if not buf and line.strip().startswith("--"):
            continue
        buf += line
        if sqlite3.complete_statement(buf):
            if buf.strip():
                out.append(buf.strip())
            buf = ""
    if buf.strip():
        out.append(buf.strip())
    return out
