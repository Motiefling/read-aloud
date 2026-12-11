"""Per-table digest of a SQLite database: row count and a SHA-256 over all rows in a
canonical order. Two databases with equal digests hold identical data.

    python -m readaloud.apps.cli.db_digest a.db [b.db]     # with two files: compare
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
import sys


def digest(path: str) -> dict[str, tuple[int, str]]:
    con = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    try:
        out = {}
        for (table,) in con.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name"):
            cols = [r[1] for r in con.execute(f'PRAGMA table_info("{table}")')]
            rows = con.execute(f'SELECT * FROM "{table}" ORDER BY {", ".join(map(str, range(1, len(cols) + 1)))}').fetchall()
            h = hashlib.sha256(json.dumps([cols, rows], default=str, ensure_ascii=False).encode()).hexdigest()
            out[table] = (len(rows), h[:16])
        return out
    finally:
        con.close()


def main(argv: list[str]) -> int:
    a = digest(argv[0])
    if len(argv) == 1:
        for t, (n, h) in a.items():
            print(f"{t:32} {n:>8} {h}")
        return 0
    b = digest(argv[1])
    diff = sorted(t for t in set(a) | set(b) if a.get(t) != b.get(t))
    for t in sorted(set(a) | set(b)):
        mark = "DIFF" if t in diff else "same"
        print(f"{mark} {t:32} {a.get(t, ('-', '-'))[0]!s:>8} {b.get(t, ('-', '-'))[0]!s:>8}")
    print("identical" if not diff else f"{len(diff)} tables differ")
    return 1 if diff else 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
