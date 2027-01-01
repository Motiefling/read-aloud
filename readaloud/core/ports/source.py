"""Source: where chapters come from. One adapter per site (proposal 3.1).

Features depend on declared capabilities: ``needs_browser`` (fetch through a headless
browser), ``has_toc`` (can list all chapters from a book page; without it the acquire stage
follows "next chapter" links), ``paginated_chapters`` (one chapter spans several pages),
``has_cover`` (the book page has a cover picture), ``has_genres`` (and the site's genre),
``tells_language`` (the book page says which language the book is in, and not all are the same).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol

from ...base.vocab import WorkKind


@dataclass(frozen=True)
class SourceCapabilities:
    needs_browser: bool = False
    has_toc: bool = False
    paginated_chapters: bool = False
    has_cover: bool = False
    has_genres: bool = False
    tells_language: bool = False


@dataclass(frozen=True)
class BookLink:
    """What a link says about the book before anything is fetched."""
    address: str                 # of the book itself, if the site has several for it
    kind: WorkKind = WorkKind.WEB_SERIAL
    language: str | None = None  # until its page says more; None: the one the server expects of web novels


@dataclass(frozen=True)
class ChapterPage:
    url: str
    title: str
    text: str                    # one paragraph per line
    next_url: str | None


@dataclass(frozen=True)
class TocEntry:
    """One line of a site's chapter list, in the site's order."""
    url: str
    title: str


@dataclass(frozen=True)
class WorkInfo:
    """What a book page says about the book. Anything it doesn't say is None."""
    title: str | None = None     # as the site writes it, without the site's own name
    cover_url: str | None = None
    genres: tuple[str, ...] = ()  # in the site's own words
    author: str | None = None
    language: str | None = None  # like "en"


class SourceError(Exception):
    """The page was fetched but couldn't be parsed (layout changed, wrong page)."""


class SourceRefused(SourceError):
    """This book can't be had, and asking again won't help. The words are for the person who added it."""


class SiteBusy(SourceError):
    """The site asked for fewer requests, or is down for the moment. ``asked``: just now; else it said so to an earlier
    request, and was left alone this time."""

    def __init__(self, words: str, retry_after_s: float, *, asked: bool = True) -> None:
        super().__init__(words)
        self.retry_after_s, self.asked = retry_after_s, asked


class Source(Protocol):
    id: str
    capabilities: SourceCapabilities

    def matches(self, url: str) -> bool: ...
    def is_chapter_url(self, url: str) -> bool: ...
    async def first_chapter_url(self, url: str) -> str:
        """A book / TOC URL -> its first chapter; a chapter URL is returned as is."""
        ...
    async def work_info(self, url: str) -> WorkInfo:
        """From the book page, also when ``url`` is one of its chapters (empty if that page can't be found)."""
        ...
    async def fetch_cover(self, cover_url: str) -> bytes:
        """``has_cover`` only."""
        ...
    async def fetch_chapter(self, url: str) -> ChapterPage: ...
    async def next_chapter_url(self, url: str) -> str | None:
        """Only the "next chapter" link of a page (to continue past the last known chapter
        without re-fetching any chapter's content, decision B)."""
        ...
    async def table_of_contents(self, url: str) -> list[TocEntry]:
        """Every chapter the book page lists (``has_toc`` only; raises ``SourceError`` otherwise)."""
        ...
    async def close(self) -> None: ...
