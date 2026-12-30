"""0006: fill in the source URLs of chapters that have none (the ones 0004 recovered), from the
site's chapter list, so acquire and "check for updates" can continue past them.

Needs option ``toc_lookup`` (``book_url -> list[TocEntry]``; the migrate CLI wires it to the
source adapters, which fetch the list). Without it the migration fails rather than being
recorded as applied without looking, unless ``skip_url_backfill`` is set; a database with no
section missing a URL needs neither. A work whose list can't be fetched is reported, not fatal:
``python -m readaloud.apps.cli.backfill_urls`` repeats the step at any time.
Details: ``url_backfill.py``. Report key: ``url_backfill``.
"""

from __future__ import annotations

from ..url_backfill import backfill_source_urls, works_missing_urls


def apply(ctx) -> None:
    if not works_missing_urls(ctx.con):
        ctx.report["url_backfill"] = {"skipped": "no chapter is missing its source URL"}
        return
    if ctx.options.get("skip_url_backfill"):
        ctx.report["url_backfill"] = {"skipped": "skip_url_backfill option set"}
        return
    lookup = ctx.options.get("toc_lookup")
    if lookup is None:
        raise RuntimeError("0006 needs the toc_lookup option (the migrate CLI provides it) to fill in missing "
                           "chapter URLs; pass skip_url_backfill to skip on purpose")
    ctx.report["url_backfill"] = backfill_source_urls(ctx.con, lookup)
