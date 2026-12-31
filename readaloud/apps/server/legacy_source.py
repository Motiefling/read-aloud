"""The old app's scraper (app/pipeline/scraper.py) behind the ``Source`` port, unchanged (step 9):
the fallback ``registry.source_for`` uses for a configured site with no adapter of its own.
Lives in the app layer because it imports the old package; it goes away with ``app/``."""

from __future__ import annotations

from ...base.config import SiteProfile
from ...core.ports.source import ChapterPage, SourceCapabilities, SourceError, WorkInfo


class LegacyScraperSource:
    def __init__(self, domain: str, profile: SiteProfile) -> None:
        self.id = domain
        self.profile = profile
        self.capabilities = SourceCapabilities(needs_browser=profile.use_browser)

    def matches(self, url: str) -> bool:
        from app.pipeline.scraper import get_site_profile
        try:
            return get_site_profile(url)[0] == self.id
        except Exception:
            return False

    def is_chapter_url(self, url: str) -> bool:
        return False

    async def first_chapter_url(self, url: str) -> str:
        from app.pipeline.scraper import resolve_start_url
        return await resolve_start_url(url)

    async def work_info(self, url: str) -> WorkInfo:
        from app.pipeline.scraper import scrape_novel_title
        return WorkInfo(title=await scrape_novel_title(url))

    async def fetch_cover(self, cover_url: str) -> bytes:
        raise SourceError(f"{self.id}: no covers through the old scraper (no has_cover)")

    async def fetch_chapter(self, url: str) -> ChapterPage:
        from app.config import settings
        from app.pipeline.scraper import _create_fetcher, get_site_profile, scrape_chapter
        domain, profile = get_site_profile(url)
        async with _create_fetcher(profile, settings.scraper) as fetch:
            r = await scrape_chapter(fetch, url, domain, profile)
        return ChapterPage(url=url, title=r["title"], text=r["chinese_text"], next_url=r["next_url"])

    async def table_of_contents(self, url: str):
        raise SourceError(f"{self.id}: the old scraper has no chapter list (no has_toc)")

    async def next_chapter_url(self, url: str) -> str | None:
        from app.config import settings
        from app.pipeline.scraper import _create_fetcher, _extract_next_url, get_site_profile
        domain, profile = get_site_profile(url)
        async with _create_fetcher(profile, settings.scraper) as fetch:
            return _extract_next_url(await fetch(url), domain, profile, url)

    async def close(self) -> None:
        pass
