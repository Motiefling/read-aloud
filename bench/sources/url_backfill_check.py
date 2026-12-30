"""Phase 2b check: fill in the missing chapter URLs on a fresh copy of the migrated dev DB, then
see whether acquire can continue past the last recovered chapter of e03116b8.

    python -m bench.sources.url_backfill_check

1. Copies ``dev-data/work/p2a_recover.db`` (0000-0004 applied) to ``dev-data/work/url_backfill/``
   and runs the pending migrations (0005, 0006) with the real chapter-list lookup. Lists are cached
   in ``dev-data/work/url_backfill/toc_cache/`` (a list saved earlier is reused, not fetched again).
2. Requests 1 new chapter of e03116b8 through the acquire pool (what "check for updates" does):
   it fetches the last chapter's page for its "next" link and, if there is one, that chapter
   (at most 2 pages). Every fetched URL is counted. Writes only the dev copy.

Writes ``bench/results/phase2b/url_backfill.json``.
"""

from __future__ import annotations

import asyncio
import json
import shutil
from pathlib import Path

from readaloud.adapters.persistence.sqlite import SqliteStore
from readaloud.adapters.persistence.sqlite.migrator import migrate
from readaloud.adapters.sources.registry import source_for
from readaloud.adapters.storage.datadir import DataDirStore
from readaloud.apps.cli.toc_lookup import make_toc_lookup
from readaloud.apps.server.acquire_pool import AcquirePool
from readaloud.apps.server.deps import ServerDeps
from readaloud.base.config import load_settings
from readaloud.base.config.loader import PROJECT_ROOT
from readaloud.base.models import VoicePreset

WORK = PROJECT_ROOT / "dev-data" / "work" / "url_backfill"
NOVEL = "e03116b8-5752-4131-9b2f-6de430c34967"
OUT = PROJECT_ROOT / "bench" / "results" / "phase2b" / "url_backfill.json"


def main() -> int:
    scraper = load_settings(PROJECT_ROOT / "config.yaml.example").scraper
    WORK.mkdir(parents=True, exist_ok=True)
    data = WORK / "data"
    if data.exists():
        shutil.rmtree(data)
    data.mkdir()
    db = data / "audiobooks.db"
    shutil.copy(PROJECT_ROOT / "dev-data" / "work" / "p2a_recover.db", db)
    fetched: list[str] = []

    class Counting:
        def __init__(self, inner):
            self.inner = inner

        async def get(self, u, **kw):
            fetched.append(u)
            return await self.inner.get(u, **kw)

        async def close(self):
            await self.inner.close()

    def counted(url):
        src = source_for(url, scraper)
        src.fetcher = Counting(src.fetcher)
        return src

    lookup = make_toc_lookup(scraper, WORK / "toc_cache", source_factory=counted)
    report = migrate(db, now="2026-12-12 00:00:00", options={"skip_orphan_recovery": True, "toc_lookup": lookup})
    bf = report["url_backfill"]
    list_urls = list(fetched)

    d = ServerDeps(store=SqliteStore(db), files=DataDirStore(data),
                   render_preset=lambda: VoicePreset.single("af_bella", "kokoro", legacy=True), acquire_source=counted)
    with d.store.session() as s:
        last = s.works.last_section(NOVEL)
        before_n = len(s.works.sections(NOVEL))
        s.acquire.request(NOVEL, remaining=1, start_url=None, requested_by="phase2b-check", now=d.now())
    fetched.clear()
    asyncio.run(AcquirePool(d, counted, delay_s=scraper.request_delay_seconds).run_once())
    with d.store.session() as s:
        req = s.acquire.get(NOVEL)
        after = s.works.sections(NOVEL)
        new = [{"number": x.number, "title": x.title, "url": x.source_ref} for x in after[before_n:]]
    w = bf["works"][NOVEL]
    out = {"migration": {k: v for k, v in bf.items() if k != "works"}, "works": bf["works"],
           "chapter_list_requests": list_urls,
           "continue": {"last_chapter": {"number": last.number, "url": last.source_ref},
                        "requests": list(fetched), "request_state": req.state, "error": req.last_error,
                        "new_chapters": new, "list_last_entry": w.get("last_list_entry")}}
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(out, indent=1, ensure_ascii=False), encoding="utf-8")
    print(json.dumps({"migration": out["migration"], "list_requests": len(list_urls), "continue": out["continue"]},
                     indent=1, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
