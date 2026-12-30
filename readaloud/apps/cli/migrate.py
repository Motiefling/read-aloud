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

from ...adapters.persistence.sqlite.migrator import MigrationFailed, migrate
from ...base.clock import SystemClock, format_ts
from ...base.config import load_settings
from .toc_lookup import make_toc_lookup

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
    ap.add_argument("--create", action="store_true",
                    help="create a new, empty database at --db (the server never creates one)")
    ap.add_argument("--target", type=int, help="stop after this migration number")
    ap.add_argument("--now", help="timestamp to record (default: current UTC time)")
    ap.add_argument("--legacy-novels", type=Path,
                    help="folder of <novel_id>/ dirs: the import checks MP3s against it and 0004 recovers "
                         "chapter files without rows from it (listing only; nothing is written there)")
    ap.add_argument("--skip-orphan-recovery", action="store_true",
                    help="apply 0004 without recovering chapter files (it is then never run again)")
    ap.add_argument("--skip-url-backfill", action="store_true",
                    help="apply 0006 without fetching chapter lists to fill in missing chapter URLs")
    ap.add_argument("--toc-cache", type=Path, help="0006: save fetched chapter lists here and reuse them")
    ap.add_argument("--catalog-owner", help="0008: the login recorded as having added the existing works "
                                             "(default: a guess, the most active user; the report says which)")
    ap.add_argument("--config", type=Path, help="config file (default: READ_ALOUD_CONFIG or config.yaml)")
    ap.add_argument("--voice", default=None, help="voice of migrated renders (default: tts.voice from config)")
    ap.add_argument("--keep-local-user", action="store_true",
                    help="don't merge the 'local' user into the main listener (tests only)")
    ap.add_argument("--report", type=Path, help="write the JSON report here")
    args = ap.parse_args(argv)

    check_safe(args.db)
    if not args.db.exists() and not args.create:
        sys.exit(f"{args.db} does not exist (pass --create to make a new, empty database)")
    if args.db.exists() and args.create:
        sys.exit(f"{args.db} already exists; --create only makes new databases")
    settings = load_settings(args.config)
    tts = settings.tts
    options = {"voice": args.voice or tts.voice, "speed": tts.speed, "tts_engine": tts.engine,
               "site_aliases": settings.scraper.alias_map()}   # D16: alias domains dedup with their site
    if args.legacy_novels:
        options["legacy_novels"] = args.legacy_novels
    if args.skip_orphan_recovery:
        options["skip_orphan_recovery"] = True
    if args.skip_url_backfill:
        options["skip_url_backfill"] = True
    else:
        options["toc_lookup"] = make_toc_lookup(settings.scraper, args.toc_cache)
    if args.catalog_owner:
        options["catalog_owner"] = args.catalog_owner
    if args.keep_local_user:
        options["merge_into_owner"] = [""]
    try:
        report = migrate(args.db, now=args.now or format_ts(SystemClock().now()), dry_run=args.dry_run,
                         target=args.target, options=options)
    except MigrationFailed as e:
        if args.report:
            args.report.write_text(json.dumps(e.report, indent=2, default=str, ensure_ascii=False), encoding="utf-8")
        print(f"migration failed and was rolled back: {e}", file=sys.stderr)
        return 1
    text = json.dumps(report, indent=2, default=str, ensure_ascii=False)
    if args.report:
        args.report.write_text(text, encoding="utf-8")
    print(json.dumps({k: report[k] for k in ("applied", "schema_version", "dry_run") if k in report}))
    v = report.get("visibility")
    if v:   # checked at cutover: must be the main listener's login
        print(f"catalog owner: {v['owner'] or '(none)'} ({v['chosen_by']}), applied to {v['applied_to']} "
              f"of {v['works']} works")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
