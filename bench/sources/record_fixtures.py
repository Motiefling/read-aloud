"""Record 1-2 chapter pages per site for the source adapter tests (step 10).

    python -m bench.sources.record_fixtures [--sites funs.me,ttkan.co,...]

Saves pages under tests/fixtures/sources/<site>/ (gitignored: novel text) with an index of
URLs and what each page is. Waits the configured request delay between requests, and keeps the
count to a minimum: a chapter page and the one after it, per site (dxmwx: a book and range page
first, since no dev novel comes from it). Writes a summary of what worked to summary.json.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import re
from pathlib import Path

from readaloud.adapters.sources.fetch import Recording
from readaloud.adapters.sources.registry import SITES, source_for
from readaloud.base.config import load_settings
from readaloud.base.config.loader import PROJECT_ROOT

OUT = PROJECT_ROOT / "tests" / "fixtures" / "sources"
START = {   # one chapter URL per site, from the dev database (first chapters of real novels)
    "funs.me": "https://funs.me/mtext/2575/07240001.html",
    "ttkan.co": "https://www.ttkan.co/novel/pagea/kaiqiheikejishidai-pangdafu_1.html",
    "piaotia.com": "https://www.piaotia.com/html/15/15314/10636849.html",
    "ixdzs8.com": "https://ixdzs8.com/read/306406/p7.html",
    "dxmwx.org": "https://www.dxmwx.org/",
}


async def record(site: str, scraper, delay: float) -> dict:
    folder = OUT / site
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "index.tsv").unlink(missing_ok=True)
    cls = SITES[site]
    src = cls(scraper.sites[site], scraper)
    src.fetcher = Recording(src.fetcher, folder)
    out = {"site": site, "needs_browser": src.capabilities.needs_browser, "pages": []}
    try:
        url = START[site]
        if site == "dxmwx.org":       # find a book from the home page, then its first chapter
            home = await src.fetcher.get(url)
            books = re.findall(r'href="(/book/\d+\.html)"', home)
            if not books:
                raise RuntimeError("no book link on the home page")
            await asyncio.sleep(delay)
            url = await src.first_chapter_url("https://www.dxmwx.org" + books[0])
            await asyncio.sleep(delay)
        for _ in range(2):
            page = await src.fetch_chapter(url)
            out["pages"].append({"url": url, "title": page.title, "chars": len(page.text),
                                 "paragraphs": len(page.text.splitlines()), "next_url": page.next_url})
            if not page.next_url:
                break
            url = page.next_url
            await asyncio.sleep(delay)
        out["ok"] = all(p["chars"] > 200 for p in out["pages"])
    except Exception as e:
        out["ok"] = False
        out["error"] = f"{type(e).__name__}: {e}"
    finally:
        await src.close()
    return out


async def main_async(sites: list[str]) -> list[dict]:
    scraper = load_settings(PROJECT_ROOT / "config.yaml.example").scraper
    results = []
    for site in sites:
        r = await record(site, scraper, scraper.request_delay_seconds * 2)
        print(json.dumps(r, ensure_ascii=False), flush=True)
        results.append(r)
    return results


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--sites", default=",".join(START))
    a = ap.parse_args()
    results = asyncio.run(main_async(a.sites.split(",")))
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / "summary.json").write_text(json.dumps(results, ensure_ascii=False, indent=1), encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
