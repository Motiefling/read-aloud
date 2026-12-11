"""funs.me: content in the configured selector; no title element (the "第N章 ..." text node);
"next" is a bare link reading 下一頁; the book page lists every chapter (as /text/ links,
served at /mtext/)."""

from __future__ import annotations

import re
from urllib.parse import urljoin

from ....core.ports.source import SourceCapabilities
from ..base import SiteSource

_CH_NUM = r"[\d一二三四五六七八九十百千零〇]+"


class FunsMe(SiteSource):
    id = "funs.me"
    declared = SourceCapabilities(has_toc=True, has_cover=True)
    chapter_pattern = re.compile(r"/m?text/\d+/\d+\.html")

    def title_fallback(self, soup):
        sel = self.profile.content_selector or "#ChSize"
        content_id = sel.lstrip("#") if sel.startswith("#") else None
        for node in soup.find_all(string=re.compile(rf"第{_CH_NUM}章")):
            parent = node.parent
            if parent is None or getattr(parent, "name", None) in {"title", "script", "style"}:
                continue
            if content_id and (parent.get("id") == content_id or parent.find_parent(id=content_id)):
                continue
            return node.strip()
        return None

    def next_link(self, soup, url):
        a = self.link_with_text(soup, "下一頁")
        if a is None:
            return None
        nxt = urljoin(url, a["href"])
        return nxt if (re.search(r"/m?text/\d+/\d+\.html", nxt) or re.match(r"\d+\.html$", a["href"])) else None

    def toc_urls(self, soup, url):
        return [urljoin(url, a["href"].replace("/text/", "/mtext/")) for a in soup.find_all("a", href=True)
                if re.search(r"/text/\d+/\d+\.html$", a["href"])]

    async def first_chapter_url(self, url):
        if re.search(r"/text/\d+/\d+\.html", url):
            return url.replace("/text/", "/mtext/")
        return await super().first_chapter_url(url)
