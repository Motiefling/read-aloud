"""Apply database migrations.

    python -m readaloud.apps.cli.migrate --db dev-data/work/copy.db [--dry-run] [--report out.json]

Refuses to touch a database on the shared drive (N:) or the dev-data master copy: run it
on a copy. The import migration's options are passed through (see 0002_import_legacy).
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from ...adapters.persistence.sqlite.migrator import migrate
from ...base.clock import SystemClock, format_ts

PROTECTED = [Path("dev-data/audiobooks.db")]


def check_safe(db: Path) -> None:
    resolved = db.resolve()
    if resolved.drive.upper() == "N:":
        sys.exit(f"refusing to migrate {db}: databases on N: are production or shared")
    for p in PROTECTED:
        if p.exists() and resolved == p.resolve():
            sys.exit(f"refusing to migrate {db}: it is the dev-data master copy; migrate a copy")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--db", required=True, type=Path)
    ap.add_argument("--dry-run", action="store_true", help="apply, report, then roll back")
    ap.add_argument("--target", type=int, help="stop after this migration number")
    ap.add_argument("--now", help="timestamp to record (default: current UTC time)")
    ap.add_argument("--legacy-files", type=Path, help="data dir whose novels/ the import checks MP3s against (read only)")
    ap.add_argument("--voice", default=None, help="voice of migrated renders (default: tts.voice from config)")
    ap.add_argument("--report", type=Path, help="write the JSON report here")
    args = ap.parse_args(argv)

    check_safe(args.db)
    if not args.db.exists():
        sys.exit(f"{args.db} does not exist")
    options = {k: v for k, v in {"legacy_files": args.legacy_files, "voice": args.voice}.items() if v}
    report = migrate(args.db, now=args.now or format_ts(SystemClock().now()), dry_run=args.dry_run,
                     target=args.target, options=options)
    text = json.dumps(report, indent=2, default=str, ensure_ascii=False)
    if args.report:
        args.report.write_text(text, encoding="utf-8")
    print(json.dumps({k: report[k] for k in ("applied", "schema_version", "dry_run") if k in report}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
