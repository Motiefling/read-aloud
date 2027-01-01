"""dxmwx.org: "next" reads 下一章, and a link ending in _0.html means there is none; the book
page lists chapter ranges, each range page lists chapters (two-level table of contents)."""

from __future__ import annotations

import asyncio
import re
from urllib.parse import urljoin

from ....core.ports.source import SourceCapabilities, SourceError, TocEntry
from ..base import SiteSource


class Dxmwx(SiteSource):
    id = "dxmwx.org"
    declared = SourceCapabilities(has_toc=True)
    chapter_pattern = re.compile(r"/read/\d+_\d+\.html")

    def next_link(self, soup, url):
        a = self.link_with_text(soup, "下一章")
        if a is None or a["href"].endswith("_0.html"):
            return None
        return urljoin(url, a["href"])

    def range_urls(self, soup, url):
        return [urljoin(url, a["href"]) for a in soup.find_all("a", href=True)
                if re.search(r"/chapternum/\d+/\d+_\d+\.html$", a["href"])]

    def toc_entries(self, soup, url):
        return [TocEntry(urljoin(url, a["href"]), a.get_text(strip=True)) for a in soup.find_all("a", href=True)
                if re.search(r"/read/\d+_\d+\.html$", a["href"])]

    async def first_chapter_url(self, url):
        if self.is_chapter_url(url):
            return url
        ranges = self.range_urls(self.soup(await self.fetcher.get(url)), url)
        if not ranges:
            raise SourceError(f"no chapter ranges on {url}")
        await asyncio.sleep(self.scraper.request_delay_seconds)
        chapters = self.toc_entries(self.soup(await self.fetcher.get(ranges[0])), ranges[0])
        if not chapters:
            raise SourceError(f"no chapters on {ranges[0]}")
        return chapters[0].url

    async def table_of_contents(self, url):
        entries = []
        for page in dict.fromkeys(self.range_urls(self.soup(await self.fetcher.get(url)), url)):
            await asyncio.sleep(self.scraper.request_delay_seconds)
            found = self.toc_entries(self.soup(await self.fetcher.get(page)), page)
            if not found:                # a gap in the list would be a gap in the book
                raise SourceError(f"no chapters on {page}")
            entries += found
        if not entries:
            raise SourceError(f"no chapter ranges on {url}")
        return entries
