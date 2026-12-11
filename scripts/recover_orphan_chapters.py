"""Recover chapters whose rows were lost but whose Chinese text is still on disk (old schema).

For the CURRENT app (app/), before the restructure's cutover. Instructions for running it:
docs/restructure/recovery_instructions.md.

Why: in the old app, dismissing or cancelling a job (for example the "interrupted" job the PWA
shows after a server restart) deletes every chapter that isn't translated yet, but leaves
their ``chapter_NNNN.zh.txt`` files behind (bug 17). This script puts a ``scraped`` row back
for each such file, so the old pipeline translates and narrates it again. The text is the
original scrape: nothing is fetched from the site.

    python scripts/recover_orphan_chapters.py --db <audiobooks.db> --novels-dir <data_dir>/novels \
        --backup <copy of audiobooks.db> [--novel <novel_id>] [--apply]

- Dry run by default: lists what it would insert and changes nothing.
- ``--apply`` inserts the rows (one transaction) and adds them to the novel's total_chapters.
- Refuses to run unless ``--backup`` names an existing SQLite copy of the database.
- Recovered rows have no title and no source URL (the text file has neither). Consequence:
  "Check for updates" on that novel fails until a later chapter with a URL exists; "Scrape more
  chapters" still works (it starts from the last narrated chapter).
- Skips empty files, folders of novels that no longer exist, and numbers that already have a row.

Standard library only, so it runs wherever the database is. Stop the server first.
"""

from __future__ import annotations

import argparse
import os
import re
import sqlite3
import sys
import uuid
from pathlib import Path

ZH_FILE = re.compile(r"^chapter_(\d+)\.zh\.txt$")


def find_orphans(con: sqlite3.Connection, novels_dir: Path, only: str | None = None) -> list[dict]:
    """One entry per novel with recoverable files: id, title, numbers to insert, skipped empties."""
    novels = {r[0]: r[1] for r in con.execute("SELECT id, title FROM novels")}
    out = []
    for entry in sorted(os.scandir(novels_dir), key=lambda e: e.name):
        if not entry.is_dir() or entry.name not in novels or (only and entry.name != only):
            continue
        have = {r[0] for r in con.execute("SELECT chapter_number FROM chapters WHERE novel_id = ?", (entry.name,))}
        sizes = {}
        with os.scandir(entry.path) as it:
            for f in it:
                m = ZH_FILE.match(f.name)
                if m:
                    sizes[int(m.group(1))] = f.stat().st_size
        missing = sorted(n for n in sizes if n not in have)
        numbers = [n for n in missing if sizes[n] > 0]
        if missing:
            out.append({"novel_id": entry.name, "title": novels[entry.name], "numbers": numbers,
                        "empty_skipped": [n for n in missing if sizes[n] == 0], "existing_rows": len(have)})
    return out


def ranges(nums: list[int]) -> str:
    out, start, prev = [], None, None
    for n in sorted(nums) + [None]:
        if start is not None and (n is None or n != prev + 1):
            out.append(str(start) if start == prev else f"{start}-{prev}")
            start = None
        if n is not None and start is None:
            start = n
        prev = n
    return ", ".join(out) or "-"


def check_backup(db: Path, backup: Path | None) -> str | None:
    """Why the backup isn't acceptable, or None if it is."""
    if backup is None:
        return "no --backup given: make a copy of the database first and pass its path"
    if not backup.is_file():
        return f"backup {backup} does not exist"
    if backup.resolve() == db.resolve():
        return "--backup is the database itself; pass the path of a separate copy"
    try:
        bcon = sqlite3.connect(f"file:{backup.as_posix()}?mode=ro", uri=True)
        try:
            n = bcon.execute("SELECT COUNT(*) FROM chapters").fetchone()[0]
        finally:
            bcon.close()
    except sqlite3.Error as e:
        return f"backup {backup} is not a readable copy of the database ({e})"
    if n == 0:
        return f"backup {backup} has no chapters; is it the right file?"
    return None


def apply(con: sqlite3.Connection, found: list[dict]) -> int:
    inserted = 0
    con.execute("BEGIN IMMEDIATE")
    try:
        for f in found:
            for n in f["numbers"]:
                con.execute("INSERT INTO chapters (id, novel_id, chapter_number, title, source_url, status) "
                            "VALUES (?, ?, ?, NULL, NULL, 'scraped')", (str(uuid.uuid4()), f["novel_id"], n))
            con.execute("UPDATE novels SET total_chapters = total_chapters + ?, updated_at = CURRENT_TIMESTAMP "
                        "WHERE id = ?", (len(f["numbers"]), f["novel_id"]))
            inserted += len(f["numbers"])
        con.execute("COMMIT")
    except BaseException:
        con.execute("ROLLBACK")
        raise
    return inserted


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--db", required=True, type=Path, help="the old app's audiobooks.db")
    ap.add_argument("--novels-dir", required=True, type=Path, help="<data_dir>/novels (read only)")
    ap.add_argument("--backup", type=Path, help="an existing copy of the database (required)")
    ap.add_argument("--novel", help="only this novel id")
    ap.add_argument("--apply", action="store_true", help="insert the rows (default: dry run)")
    args = ap.parse_args(argv)
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")   # titles are often Chinese

    problem = check_backup(args.db, args.backup)
    if problem:
        print(f"refusing to run: {problem}", file=sys.stderr)
        return 2
    if not args.db.is_file() or not args.novels_dir.is_dir():
        print("refusing to run: --db must be a file and --novels-dir a folder", file=sys.stderr)
        return 2

    con = sqlite3.connect(str(args.db), isolation_level=None)
    try:
        found = find_orphans(con, args.novels_dir, args.novel)
        total = sum(len(f["numbers"]) for f in found)
        mode = "APPLY" if args.apply else "DRY RUN (nothing changed; add --apply to insert)"
        print(f"{mode}: {total} chapter rows to insert in {sum(1 for f in found if f['numbers'])} novel(s)")
        for f in found:
            print(f"  {f['novel_id']}  {f['title']}: {len(f['numbers'])} chapters ({ranges(f['numbers'])}); "
                  f"{f['existing_rows']} rows already" +
                  (f"; {len(f['empty_skipped'])} empty files skipped ({ranges(f['empty_skipped'])})"
                   if f["empty_skipped"] else ""))
        if args.apply and total:
            n = apply(con, found)
            print(f"inserted {n} rows with status 'scraped'. Put the novel(s) in the queue to translate them.")
    finally:
        con.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
