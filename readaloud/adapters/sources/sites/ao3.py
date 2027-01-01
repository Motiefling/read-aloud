"""archiveofourown.org (Archive of Our Own): stories in many languages, mostly English. Any link into a story is the
story, from its first chapter. ``/navigate`` lists the chapters.

Only what everybody can read without an account. Its robots.txt keeps programs out of ``/downloads/`` and the searches,
so chapters are read from their own pages, one at a time and slowly (``request_delay_seconds`` in the config)."""

from __future__ import annotations

import re
from urllib.parse import urljoin, urlsplit

from ....base.vocab import WorkKind
from ....core.ports.source import BookLink, SourceCapabilities, SourceError, SourceRefused, TocEntry
from ..base import SiteSource
from ..fetch import PageGone, TurnedAway
from ..prose import paragraphs

HOME = "https://archiveofourown.org"
_STORY = re.compile(r"/works/(\d+)(?:/|$)")
_CHAPTER = re.compile(r"/works/(\d+)/chapters/(\d+)")
_LANGUAGES = {"english": "en", "中文-普通话 國語": "zh"}          # by name, for a page without the code
_ONLY_PICTURES = "This chapter has no text."

NOT_A_STORY = "This AO3 link isn’t a story. Open the story itself and copy that link."
A_SERIES = "This AO3 link is a series. Add its stories one by one."
LOCKED = "Only people signed in to AO3 can read this story, so it can’t be added."
HIDDEN = "This story hasn’t been revealed on AO3 yet. Try again once it is."
TURNED_AWAY = "AO3 doesn’t let this app in right now. Download the story there as an EPUB and add the file instead."
GONE = "AO3 has no story at this link. It may have been deleted."


def _text(element) -> str | None:
    return " ".join(element.get_text().split()) or None if element is not None else None


class Ao3(SiteSource):
    id = "archiveofourown.org"
    declared = SourceCapabilities(has_toc=True, tells_language=True)
    chapter_pattern = _CHAPTER
    kind = WorkKind.AO3

    @classmethod
    def book_link(cls, url):
        path = urlsplit(url.strip()).path
        story = _STORY.search(path)                      # also below /collections/<name>
        if story is None:
            raise SourceRefused(A_SERIES if path.startswith("/series/") else NOT_A_STORY)
        return BookLink(f"{HOME}/works/{story[1]}", cls.kind, "en")

    def book_url(self, url):
        return self.book_link(url).address

    @staticmethod
    def _chapter_url(url: str) -> str:
        m = _CHAPTER.search(url)
        if m is None:
            raise SourceError(f"not a chapter: {url}")
        return f"{HOME}/works/{m[1]}/chapters/{m[2]}"

    # ---------------- pages ----------------
    async def page(self, url, referer=None):
        try:
            return await super().page(f"{url}?view_adult=true", referer)      # else some stories ask first
        except PageGone:
            raise SourceRefused(GONE) from None
        except TurnedAway:
            raise SourceRefused(TURNED_AWAY) from None

    def soup(self, html):
        soup = super().soup(html)
        if soup.select_one("#chapters, ol.chapter.index, dl.work.meta") is None:       # else the words could be the story's
            words = _text(soup.select_one("#main")) or ""
            if soup.select_one("#main.sessions-new") or "available to registered users" in words:
                raise SourceRefused(LOCKED)
            if "will be revealed soon" in words:
                raise SourceRefused(HIDDEN)
        return soup

    # ---------------- the story ----------------
    def book_title(self, soup):
        return _text(soup.select_one("h2.title.heading"))

    def author(self, soup):
        return _text(soup.select_one("h3.byline.heading"))

    def language(self, soup):
        said = soup.select_one("dd.language")
        code = said.get("lang") if said is not None else None
        return code.lower().split("-")[0] if code else _LANGUAGES.get((_text(said) or "").lower())

    def toc_entries(self, soup, url):
        return [TocEntry(self._chapter_url(urljoin(HOME, a["href"])), _text(a) or "")
                for a in soup.select("ol.chapter.index a[href]") if _CHAPTER.search(a["href"])]

    async def table_of_contents(self, url):
        entries = self.toc_entries(await self.page(f"{self.book_url(url)}/navigate"), url)
        if not entries:
            raise SourceError(f"no chapters found for {url}")
        return entries

    async def first_chapter_url(self, url):
        return self._chapter_url(url) if self.is_chapter_url(url) else (await self.table_of_contents(url))[0].url

    # ---------------- a chapter ----------------
    async def fetch_chapter(self, url):
        url = self._chapter_url(url)
        soup = await self.page(url)
        return self.chapter(soup, url)

    def parse_title(self, soup):
        title = _text(soup.select_one(self.profile.title_selector)) if self.profile.title_selector else None
        return re.sub(r"\s+:", ":", title) if title else self.book_title(soup) or "Untitled"

    def clean_content(self, element):
        for heading in element.select(".landmark"):      # "Chapter Text", for screen readers
            heading.decompose()

    def text_of(self, element):
        return "\n".join(paragraphs(element)) or _ONLY_PICTURES

    def parse_next(self, soup, url):
        following = super().parse_next(soup, url)
        return self._chapter_url(following) if following else None
