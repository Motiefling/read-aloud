"""piaotia.com (GBK, behind Cloudflare): the content element also holds navigation (h1, tables,
links), stripped before reading the text; "next" reads 下一章 with a numeric href; the book
info page points to a chapter list at /html/{group}/{id}/."""

from __future__ import annotations

import re
from urllib.parse import urljoin

from ....core.ports.source import SourceCapabilities
from ..base import SiteSource


class Piaotia(SiteSource):
    id = "piaotia.com"
    declared = SourceCapabilities(needs_browser=True, has_toc=True, has_cover=True, has_genres=True)
    chapter_pattern = re.compile(r"/html/\d+/\d+/\d+\.html")

    def book_url(self, url):
        return re.sub(r"/html/(\d+)/(\d+)/?(?:[/?#].*)?$", r"/bookinfo/\1/\2.html", url)

    def cover_url(self, soup, url):
        """The page head names no picture; the one of this book is in the table with its details."""
        m = re.search(r"/bookinfo/(\d+/\d+)\.html", url)
        img = soup.find("img", src=re.compile(rf"/files/article/image/{m.group(1)}/")) if m else None
        return urljoin(url, img["src"]) if img else None

    def genres(self, soup):
        """A table cell of its own: "类    别：玄幻魔法"."""
        cells = (re.fullmatch(r"类别：(.{1,12})", re.sub(r"\s", "", td.get_text())) for td in soup.select("td:not(:has(td))"))
        return [m.group(1) for m in cells if m]

    def clean_content(self, element):
        for tag in element.find_all(["h1", "table", "div", "a", "script"]):
            tag.decompose()

    def parse_chapter(self, html, url):
        # title and next link first: cleaning the content element removes them from the soup
        return super().parse_chapter(html, url)

    def next_link(self, soup, url):
        a = self.link_with_text(soup, "下一章")
        return urljoin(url, a["href"]) if a is not None and re.match(r"\d+\.html$", a["href"]) else None

    def toc_urls(self, soup, url):
        return [urljoin(url, a["href"]) for a in soup.find_all("a", href=True) if re.match(r"\d+\.html$", a["href"])]

    async def first_chapter_url(self, url):
        m = re.search(r"/bookinfo/(\d+)/(\d+)\.html", url)
        if m:
            url = urljoin(url, f"/html/{m.group(1)}/{m.group(2)}/")
        return await super().first_chapter_url(url)
