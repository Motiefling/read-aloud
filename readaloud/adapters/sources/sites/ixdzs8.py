"""ixdzs8.com (browser check on chapter pages): "next" reads 下一章 with a /read/{id}/p{n}.html
href; its AJAX chapter list is unreliable, so a book URL starts at p1 and follows next links."""

from __future__ import annotations

import re
from urllib.parse import urljoin

from ....core.ports.source import SourceCapabilities
from ..base import SiteSource


class Ixdzs8(SiteSource):
    id = "ixdzs8.com"
    declared = SourceCapabilities(needs_browser=True, has_toc=False, has_cover=True)
    chapter_pattern = re.compile(r"/read/\d+/p\d+\.html")

    def book_url(self, url):
        return re.sub(r"(/read/\d+/)p\d+\.html.*$", r"\1", url)

    def next_link(self, soup, url):
        a = self.link_with_text(soup, "下一章")
        return urljoin(url, a["href"]) if a is not None and re.search(r"/read/\d+/p\d+\.html", a["href"]) else None

    async def first_chapter_url(self, url):
        if self.is_chapter_url(url):
            return url
        if re.search(r"/read/\d+/?$", url):
            return urljoin(url.rstrip("/") + "/", "p1.html")
        return url
