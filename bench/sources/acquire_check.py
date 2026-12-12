"""Step 9 check: the new acquire pool on a fresh copy of the migrated dev DB, fetching up to 5
new chapters of one real novel (766e02c8, funs.me, 5 chapters known), compared with the old
scraper's extraction of the same pages. Pages are recorded once and both paths read them, so
the site is asked only once per page. Writes bench/results/phase2a/acquire_check.json.
"""

from __future__ import annotations

import asyncio
import copy
import json
import shutil
import time
from pathlib import Path

from bs4 import BeautifulSoup

from readaloud.adapters.persistence.sqlite import SqliteStore
from readaloud.adapters.sources.fetch import HttpFetcher, Recording
from readaloud.adapters.sources.registry import source_for
from readaloud.adapters.storage.datadir import DataDirStore
from readaloud.apps.server.acquire_pool import AcquirePool
from readaloud.apps.server.deps import ServerDeps
from readaloud.base.config import load_settings
from readaloud.base.config.loader import PROJECT_ROOT
from readaloud.base.models import VoicePreset

WORK = PROJECT_ROOT / "dev-data" / "work" / "acquire_check"
NOVEL = "766e02c8-053d-4e07-9724-57353d8c6d42"


def main() -> int:
    scraper = load_settings(PROJECT_ROOT / "config.yaml.example").scraper
    if WORK.exists():
        shutil.rmtree(WORK)
    (WORK / "data" / "novels").mkdir(parents=True)
    shutil.copytree(PROJECT_ROOT / "dev-data" / "novels" / NOVEL, WORK / "data" / "novels" / NOVEL)
    db = WORK / "data" / "audiobooks.db"
    shutil.copy(PROJECT_ROOT / "dev-data" / "work" / "p2a_recover.db", db)
    from readaloud.adapters.persistence.sqlite.migrator import migrate
    migrate(db, now="2026-12-11 00:00:00", options={"skip_orphan_recovery": True, "skip_url_backfill": True})   # pending ones only (0005)
    pages_dir = WORK / "pages"
    fetched: list[str] = []

    def factory(url):
        src = source_for(url, scraper)
        inner = Recording(src.fetcher, pages_dir)
        class Counting:
            async def get(self, u):
                fetched.append(u)
                return await inner.get(u)
            async def close(self):
                await inner.close()
        src.fetcher = Counting()
        return src

    d = ServerDeps(store=SqliteStore(db), files=DataDirStore(WORK / "data"),
                   render_preset=lambda: VoicePreset.single("af_bella", "kokoro", legacy=True), acquire_source=factory)
    with d.store.session() as s:
        before = [(x.number, x.source_ref) for x in s.works.sections(NOVEL)]
        s.acquire.request(NOVEL, remaining=5, start_url=None, requested_by="phase2a-check", now=d.now())
    pool = AcquirePool(d, factory, delay_s=scraper.request_delay_seconds)
    t0 = time.perf_counter()
    asyncio.run(pool.run_once())
    took = time.perf_counter() - t0

    from app.config import SiteProfile as OldProfile
    from app.pipeline import scraper as old
    import yaml
    prof = OldProfile.model_validate(yaml.safe_load((PROJECT_ROOT / "config.yaml.example").read_text(encoding="utf-8"))
                                     ["scraper"]["sites"]["funs.me"])
    index = dict(reversed(line.split("\t")) for line in (pages_dir / "index.tsv").read_text(encoding="utf-8").splitlines())
    rows = []
    with d.store.session() as s:
        req = s.acquire.get(NOVEL)
        for x in s.works.sections(NOVEL):
            if (x.number, x.source_ref) in before:
                continue
            doc = d.files.read_doc(NOVEL, x.id)
            html = (pages_dir / index[x.source_ref]).read_text(encoding="utf-8")
            soup = BeautifulSoup(html, "lxml")
            old_title = old._extract_title(soup, "funs.me", prof)
            old_text = old._extract_content(copy.copy(soup), "funs.me", prof, x.source_ref)
            new_text = "\n".join(b.text for b in doc.source.blocks)
            old_lines = [l for l in old_text.splitlines() if l.strip()]
            rows.append({"number": x.number, "url": x.source_ref, "title_same": old_title == x.title,
                         "text_same": old_lines == new_text.splitlines(), "blocks": len(doc.source.blocks),
                         "chars": len(new_text), "status": s.works.statuses(section_id=x.id)[x.id]})
    out = {"novel": NOVEL[:8], "known_before": len(before), "requests": len(fetched), "fetched_urls": fetched,
           "new_chapters": rows, "request_state": req.state, "fetched": req.fetched, "seconds": round(took, 1),
           "all_same": all(r["title_same"] and r["text_same"] for r in rows),
           "existing_refetched": [u for u in fetched if u in {b[1] for b in before}][1:]}
    (PROJECT_ROOT / "bench" / "results" / "phase2a").mkdir(parents=True, exist_ok=True)
    (PROJECT_ROOT / "bench" / "results" / "phase2a" / "acquire_check.json").write_text(json.dumps(out, indent=1, ensure_ascii=False), encoding="utf-8")
    print(json.dumps({k: v for k, v in out.items() if k != "fetched_urls"}, indent=1, ensure_ascii=False))
    return 0 if out["all_same"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
