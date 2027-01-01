"""funs.me: content in the configured selector; no title element (the "第N章 ..." text node);
"next" is a bare link reading 下一頁; the book page names the newest chapter, lists the first 30
(as /text/ links, served at /mtext/) and links to the complete list."""

from __future__ import annotations

import re
from urllib.parse import urljoin

from ....core.ports.source import SourceCapabilities, TocEntry
from ..base import SiteSource

_CH_NUM = r"[\d一二三四五六七八九十百千零〇]+"


class FunsMe(SiteSource):
    id = "funs.me"
    declared = SourceCapabilities(has_toc=True, has_cover=True, has_genres=True)
    chapter_pattern = re.compile(r"/m?text/\d+/\d+\.html")

    def book_url(self, url):
        return re.sub(r"/m?text/(\d+)/\d+\.html.*$", r"/book/\1.html", url)

    def cover_url(self, soup, url):
        m = re.search(r"/book/(\d+)\.html", url)
        return urljoin(url, f"/bimg/{m.group(1)}.jpg") if m else super().cover_url(soup, url)

    def genres(self, soup):
        label = soup.find(string=re.compile("小說分類"))
        link = label.find_next("a") if label else None
        return [link.get_text(strip=True)] if link else []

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

    def toc_entries(self, soup, url):
        """Without the link to the newest chapter above the list ("最新收錄："), which isn't where the book starts."""
        return [TocEntry(urljoin(url, a["href"].replace("/text/", "/mtext/")), a.get_text(strip=True))
                for a in soup.find_all("a", href=True) if re.search(r"/text/\d+/\d+\.html$", a["href"])
                and "最新" not in str(a.previous_sibling or "")]

    def full_toc_url(self, soup, url):
        """The book page shows the first 30 chapters and a button (顯示完整章節列表) whose
        onClick goes to /book/showall.html. That page marks the session "show all" and redirects
        back to the referring book page (sometimes on the alias host), now with every chapter;
        without a Referer it answers 500. So it is fetched in the same session, with the book page
        as referrer (``SiteSource.table_of_contents``)."""
        for el in soup.find_all(["input", "button", "a"]):
            label = el.get("value") or el.get_text() or ""
            if "完整" in label:
                m = re.search(r"location\.href\s*=\s*['\"]([^'\"]+)['\"]", el.get("onclick", "") or "")
                target = m.group(1) if m else el.get("href")
                if target and not target.startswith("javascript"):
                    return urljoin(url, target)
        return None

    async def first_chapter_url(self, url):
        if re.search(r"/text/\d+/\d+\.html", url):
            return url.replace("/text/", "/mtext/")
        return await super().first_chapter_url(url)
