"""What every site adapter shares: config selectors (from the site's profile), the fetcher,
and the ``Source`` methods built on each site's parse hooks.

A site module subclasses ``SiteSource`` and fills in only what is particular to it:
``chapter_pattern`` (which URLs are chapters), ``next_link`` (how "next chapter" looks),
``title_fallback`` / ``clean_content`` if the selectors aren't enough, ``toc_entries`` /
``first_chapter_url`` for its book pages, and ``book_url`` / ``cover_url`` / ``genres`` for what
they say about the book. No ``if domain == ...`` anywhere.
"""

from __future__ import annotations

import asyncio
import re
from dataclasses import replace
from urllib.parse import urljoin, urlparse

from bs4 import BeautifulSoup

from ...base.config import ScraperSettings, SiteProfile
from ...base.vocab import WorkKind
from ...core.covers import MAX_BYTES
from ...core.ports.source import BookLink, ChapterPage, SourceCapabilities, SourceError, TocEntry, WorkInfo
from .fetch import BrowserFetcher, HttpFetcher
from .pace import pace_of


class SiteSource:
    id = ""                      # the site's domain, also its config key
    declared = SourceCapabilities()
    chapter_pattern = re.compile(r"$^")
    kind = WorkKind.WEB_SERIAL

    def __init__(self, profile: SiteProfile, scraper: ScraperSettings, fetcher=None) -> None:
        self.profile, self.scraper = profile, scraper
        self.capabilities = replace(self.declared, needs_browser=profile.use_browser or self.declared.needs_browser)
        self.fetcher = fetcher or (BrowserFetcher(scraper.user_agent, profile.browser_wait_time)
                                   if self.capabilities.needs_browser else HttpFetcher(scraper.user_agent, profile.encoding,
                                                    pace=pace_of(self.id, profile.request_delay_seconds)))

    # ---------------- identity ----------------
    def matches(self, url: str) -> bool:
        host = urlparse(url).netloc.lower().removeprefix("www.")
        return host == self.id or host in self.profile.aliases

    @classmethod
    def book_link(cls, url: str) -> BookLink:
        """Raises ``SourceRefused`` if this can't be a book."""
        return BookLink(url)

    def is_chapter_url(self, url: str) -> bool:
        return bool(self.chapter_pattern.search(url))

    # ---------------- parsing (pure; tested on recorded pages) ----------------
    def soup(self, html: str) -> BeautifulSoup:
        return BeautifulSoup(html, "lxml")

    def parse_chapter(self, html: str, url: str) -> ChapterPage:
        return self.chapter(self.soup(html), url)

    def chapter(self, soup: BeautifulSoup, url: str) -> ChapterPage:
        title = self.parse_title(soup)
        next_url = self.parse_next(soup, url)
        return ChapterPage(url=url, title=title, text=self.parse_content(soup, url), next_url=next_url)

    def parse_title(self, soup: BeautifulSoup) -> str:
        if self.profile.title_selector:
            el = soup.select_one(self.profile.title_selector)
            if el:
                return el.get_text(strip=True)
        return self.title_fallback(soup) or "Untitled"

    def title_fallback(self, soup: BeautifulSoup) -> str | None:
        return None

    def parse_content(self, soup: BeautifulSoup, url: str) -> str:
        if not self.profile.content_selector:
            raise SourceError(f"no content_selector configured for {self.id}")
        el = soup.select_one(self.profile.content_selector)
        if el is None:
            raise SourceError(f"content element {self.profile.content_selector!r} not found at {url}")
        self.clean_content(el)
        return self.text_of(el)

    def text_of(self, element) -> str:
        """One paragraph per line."""
        return element.get_text(separator="\n", strip=True)

    def clean_content(self, element) -> None:
        pass

    def parse_next(self, soup: BeautifulSoup, url: str) -> str | None:
        if self.profile.next_page_selector:
            el = soup.select_one(self.profile.next_page_selector)
            return urljoin(url, el["href"]) if el is not None and el.get("href") else None
        return self.next_link(soup, url)

    def next_link(self, soup: BeautifulSoup, url: str) -> str | None:
        return None

    @staticmethod
    def link_with_text(soup: BeautifulSoup, text: str):
        for a in soup.find_all("a", href=True):
            if text in a.get_text():
                return a
        return None

    def book_url(self, url: str) -> str:
        """The book page a chapter belongs to; sites that can't tell return the URL as it is."""
        return url

    def book_title(self, soup: BeautifulSoup) -> str | None:
        """Without brackets, the site's name and "latest chapters" (as the old app cleaned it)."""
        og = soup.find("meta", property="og:title")
        raw = (og.get("content") if og else None) or (soup.title.get_text() if soup.title else "")
        title = re.split(r"\s*[-–|]\s*", re.sub(r"[《》]", "", raw).strip())[0]
        return re.sub(r"\s*最新.*$", "", title).strip() or None

    def cover_url(self, soup: BeautifulSoup, url: str) -> str | None:
        og = soup.find("meta", property="og:image")
        return urljoin(url, og["content"]) if og and og.get("content") else None

    def genres(self, soup: BeautifulSoup) -> list[str]:
        """``has_genres`` only: in the site's own words."""
        return []

    def toc_entries(self, soup: BeautifulSoup, url: str) -> list[TocEntry]:
        """``has_toc`` only: the links to chapters on the book page, in the order of the book."""
        return []

    def full_toc_url(self, soup: BeautifulSoup, url: str) -> str | None:
        """When the book page shows only part of the list: where the complete list is."""
        return None

    def author(self, soup: BeautifulSoup) -> str | None:
        return None

    def language(self, soup: BeautifulSoup) -> str | None:
        """``tells_language`` only."""
        return None

    # ---------------- Source ----------------
    async def page(self, url: str, referer: str | None = None) -> BeautifulSoup:
        return self.soup(await self.fetcher.get(url, referer=referer) if referer else await self.fetcher.get(url))

    async def first_chapter_url(self, url: str) -> str:
        if self.is_chapter_url(url):
            return url
        if not self.capabilities.has_toc:
            raise SourceError(f"{self.id}: {url} isn't a chapter URL and the site has no table of contents")
        entries = self.toc_entries(await self.page(url), url)
        if not entries:
            raise SourceError(f"no chapters found on {url}")
        return entries[0].url

    async def work_info(self, url: str) -> WorkInfo:
        page = self.book_url(url)
        if self.is_chapter_url(page):
            return WorkInfo()
        soup = await self.page(page)
        return WorkInfo(self.book_title(soup), self.cover_url(soup, page) if self.capabilities.has_cover else None,
                        tuple(self.genres(soup)) if self.capabilities.has_genres else (),
                        self.author(soup), self.language(soup) if self.capabilities.tells_language else None)

    async def fetch_cover(self, cover_url: str) -> bytes:
        await asyncio.sleep(self.scraper.request_delay_seconds)      # the book page was just fetched
        return await self.fetcher.get_bytes(cover_url, MAX_BYTES)

    async def fetch_chapter(self, url: str) -> ChapterPage:
        return self.chapter(await self.page(url), url)

    async def next_chapter_url(self, url: str) -> str | None:
        return self.parse_next(await self.page(url), url)

    async def table_of_contents(self, url: str) -> list[TocEntry]:
        if not self.capabilities.has_toc:
            raise SourceError(f"{self.id} has no table of contents")
        if self.is_chapter_url(url):
            url = self.book_url(url)
        soup = await self.page(url)
        full = self.full_toc_url(soup, url)
        if full:
            await asyncio.sleep(self.scraper.request_delay_seconds)
            soup = await self.page(full, referer=url)    # funs.me returns to the referrer
        entries = self.toc_entries(soup, url)       # links resolve against the work's own book URL
        if not entries:
            raise SourceError(f"no chapters found on {full or url}")
        return entries

    async def close(self) -> None:
        await self.fetcher.close()
