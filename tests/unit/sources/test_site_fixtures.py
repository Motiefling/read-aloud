"""Step 10: each site adapter against recorded pages (tests/fixtures/sources/<site>/, gitignored:
novel text), compared with the old scraper's own extraction on the same HTML. Skips a site
whose pages aren't on this machine (record them with ``python -m bench.sources.record_fixtures``)."""

import copy
from pathlib import Path

import pytest
import yaml
from bs4 import BeautifulSoup

from readaloud.adapters.sources.registry import SITES, source_for
from readaloud.base.config import ScraperSettings

ROOT = Path(__file__).resolve().parents[3]
FIX = ROOT / "tests" / "fixtures" / "sources"
EXAMPLE = yaml.safe_load((ROOT / "config.yaml.example").read_text(encoding="utf-8"))["scraper"]
SCRAPER = ScraperSettings.model_validate(EXAMPLE)


def pages(site):
    idx = FIX / site / "index.tsv"
    if not idx.exists():
        return []
    out = []
    for line in idx.read_text(encoding="utf-8").splitlines():
        name, url = line.split("\t")
        out.append((url, (FIX / site / name).read_text(encoding="utf-8")))
    return out


def old_extract(site, html, url):
    """The old app's functions, with the same profile (from config.yaml.example)."""
    from app.config import SiteProfile as OldProfile
    from app.pipeline import scraper as old
    prof = OldProfile.model_validate(EXAMPLE["sites"][site])
    soup = BeautifulSoup(html, "lxml")
    title = old._extract_title(soup, site, prof)
    nxt = old._extract_next_url(soup, site, prof, url)
    text = old._extract_content(copy.copy(soup), site, prof, url)
    return title, text, nxt


@pytest.mark.parametrize("site", ["funs.me", "ttkan.co", "piaotia.com", "ixdzs8.com"])
def test_adapter_matches_the_old_scraper_on_recorded_pages(site):
    recorded = [(u, h) for u, h in pages(site) if SITES[site].chapter_pattern.search(u)]
    if not recorded:
        pytest.skip(f"no recorded pages for {site}")
    src = SITES[site](SCRAPER.sites[site], SCRAPER, fetcher=object())
    for url, html in recorded:
        page = src.parse_chapter(html, url)
        title, text, nxt = old_extract(site, html, url)
        assert (page.title, page.text, page.next_url) == (title, text, nxt), url
        assert len(page.text) > 100 and page.next_url and src.is_chapter_url(page.next_url)
        assert "\n" in page.text                         # paragraphs survive as lines


def test_capabilities_replace_the_domain_branches():
    caps = {k: SITES[k](SCRAPER.sites[k], SCRAPER, fetcher=object()).capabilities for k in SITES}
    assert {k for k, c in caps.items() if c.needs_browser} == {"ttkan.co", "piaotia.com", "ixdzs8.com"}
    assert {k for k, c in caps.items() if not c.has_toc} == {"ixdzs8.com"}     # follows next links instead


def test_registry_picks_the_site_and_its_aliases():
    assert source_for("https://www.ttkan.co/novel/pagea/x_1.html", SCRAPER, fetcher=object()).id == "ttkan.co"
    with_alias = SCRAPER.model_copy(deep=True)
    with_alias.sites["ttkan.co"].aliases = ["wa01.com"]          # a mirror seen in the real data
    assert source_for("https://www.wa01.com/novel/pagea/x_2.html", with_alias, fetcher=object()).id == "ttkan.co"


DX = """<html><body><h1>第5章 风起</h1><div id="Lab_Contents"><p>第一段。</p><p>第二段。</p></div>
<a href="/read/123_4.html">上一章</a><a href="/read/123_6.html">下一章</a></body></html>"""


def test_dxmwx_port_matches_the_old_logic_on_synthetic_pages():
    """dxmwx.org answered 520 when the fixtures were recorded (2026-12-11), so it has no real page
    yet; the port is checked against the old code on a page shaped like its layout."""
    src = SITES["dxmwx.org"](SCRAPER.sites["dxmwx.org"], SCRAPER, fetcher=object())
    for html, url in ((DX, "https://www.dxmwx.org/read/123_5.html"),
                      (DX.replace("123_6.html", "123_0.html"), "https://www.dxmwx.org/read/123_5.html")):
        page = src.parse_chapter(html, url)
        assert (page.title, page.text, page.next_url) == old_extract("dxmwx.org", html, url)


def test_unverified_sites_keep_the_old_scraper_when_a_fallback_is_given():
    seen = []
    fb = lambda key, prof: seen.append(key) or "legacy"
    assert source_for("https://www.dxmwx.org/read/1_2.html", SCRAPER, fetcher=object(), fallback=fb) == "legacy"
    assert source_for("https://funs.me/mtext/1/2.html", SCRAPER, fetcher=object(), fallback=fb).id == "funs.me"
    assert seen == ["dxmwx.org"]
