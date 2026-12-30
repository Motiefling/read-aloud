"""``book_url -> list[TocEntry]`` for migration 0006 and the ``backfill_urls`` CLI: fetches the
site's chapter list through its source adapter (capability ``has_toc``). With ``cache_dir`` a
list fetched once is saved as JSON and reused (a dry run and the real run then see the same
list, and a repeat doesn't fetch again). Sites without a list raise, which the backfill
reports for that work."""

from __future__ import annotations

import asyncio
import hashlib
import json
from pathlib import Path

from ...adapters.sources.registry import source_for
from ...base.config import ScraperSettings
from ...core.ports.source import SourceError, TocEntry


def make_toc_lookup(scraper: ScraperSettings, cache_dir: Path | None = None, source_factory=None):
    def lookup(book_url: str) -> list[TocEntry]:
        cached = None
        if cache_dir:
            cached = cache_dir / f"toc_{hashlib.sha1(book_url.encode()).hexdigest()[:12]}.json"
            if cached.exists():
                data = json.loads(cached.read_text(encoding="utf-8"))
                return [TocEntry(e["url"], e["title"]) for e in data["entries"]]
        source = source_factory(book_url) if source_factory else source_for(book_url, scraper)
        if not source.capabilities.has_toc:
            raise SourceError(f"{source.id} has no chapter list (capability has_toc)")

        async def fetch():
            try:
                return await source.table_of_contents(book_url)
            finally:
                await source.close()

        entries = asyncio.run(fetch())
        if cached:
            cache_dir.mkdir(parents=True, exist_ok=True)
            cached.write_text(json.dumps({"book_url": book_url, "entries": [e.__dict__ for e in entries]},
                                         ensure_ascii=False, indent=0), encoding="utf-8")
        return entries
    return lookup
