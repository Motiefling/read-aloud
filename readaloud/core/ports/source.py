"""Source: where chapters come from. One adapter per site (proposal 3.1).

Features depend on declared capabilities: ``needs_browser`` (fetch through a headless
browser), ``has_toc`` (can list all chapters from a book page; without it the acquire stage
follows "next chapter" links), ``paginated_chapters`` (one chapter spans several pages),
``has_cover`` (the book page has a cover picture), ``has_genres`` (it names the book's genres).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol


@dataclass(frozen=True)
class SourceCapabilities:
    needs_browser: bool = False
    has_toc: bool = False
    paginated_chapters: bool = False
    has_cover: bool = False
    has_genres: bool = False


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
    genres: tuple[str, ...] = ()    # in the site's own words


class SourceError(Exception):
    """The page was fetched but couldn't be parsed (layout changed, wrong page)."""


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
