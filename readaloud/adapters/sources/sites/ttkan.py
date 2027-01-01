"""ttkan.co: selectors do all the work (title, content, next link); the chapters page lists
every chapter."""

from __future__ import annotations

import re
from urllib.parse import urljoin

from ....core.ports.source import SourceCapabilities, TocEntry
from ..base import SiteSource


class Ttkan(SiteSource):
    id = "ttkan.co"
    declared = SourceCapabilities(has_toc=True, has_cover=True)
    chapter_pattern = re.compile(r"/novel/pagea/.+_\d+\.html")

    def book_url(self, url):
        return re.sub(r"/novel/pagea/(.+)_\d+\.html.*$", r"/novel/chapters/\1", url)

    def toc_entries(self, soup, url):
        return [TocEntry(urljoin(url, a["href"]), a.get_text(strip=True)) for a in soup.find_all("a", href=True)
                if re.search(r"/novel/pagea/.+_\d+\.html$", a["href"])]
