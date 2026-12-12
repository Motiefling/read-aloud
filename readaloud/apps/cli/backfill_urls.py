"""Fill in chapter source URLs that are missing (e.g. chapters recovered by migration 0004),
from each site's chapter list. The same step as migration 0006, repeatable at any time.

    python -m readaloud.apps.cli.backfill_urls --db dev-data/work/copy.db [--work ID] [--apply]
                                               [--toc-cache DIR] [--report out.json]

Without ``--apply`` it is a dry run: it fetches the lists and reports what it would fill and
what it couldn't match, and writes nothing. Refuses databases on N: and the dev-data master
copy, like the migrate CLI. Run it with the server stopped (or on a copy).
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from ...adapters.persistence.sqlite.connection import connect
from ...adapters.persistence.sqlite.url_backfill import backfill_source_urls
from ...base.config import load_settings
from .migrate import check_safe
from .toc_lookup import make_toc_lookup


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--db", required=True, type=Path)
    ap.add_argument("--work", help="only this work id")
    ap.add_argument("--apply", action="store_true", help="write the URLs (default: dry run)")
    ap.add_argument("--toc-cache", type=Path, help="save fetched chapter lists here and reuse them")
    ap.add_argument("--config", type=Path)
    ap.add_argument("--report", type=Path)
    a = ap.parse_args(argv)
    check_safe(a.db)
    if not a.db.exists():
        sys.exit(f"{a.db} does not exist")
    lookup = make_toc_lookup(load_settings(a.config).scraper, a.toc_cache)
    con = connect(a.db)
    try:
        con.execute("BEGIN IMMEDIATE")
        report = backfill_source_urls(con, lookup, work_id=a.work, apply=a.apply)
        con.execute("COMMIT" if a.apply else "ROLLBACK")
    finally:
        con.close()
    text = json.dumps(report, indent=2, ensure_ascii=False)
    if a.report:
        a.report.write_text(text, encoding="utf-8")
    print(json.dumps({k: v for k, v in report.items() if k != "works"}))
    for wid, w in report["works"].items():
        print(f"  {wid[:8]} {w['title']}: missing {w['missing']}, filled {w.get('filled', 0)}, "
              f"unmatched {w.get('unmatched', 0)}{'  ' + w['error'] if w.get('error') else ''}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
