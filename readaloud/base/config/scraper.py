from __future__ import annotations

from pydantic import BaseModel


class SiteProfile(BaseModel):
    """CSS selectors and URL patterns for one site. Moves into per-site adapter config at
    step 10; kept field-for-field identical to the old app until then."""
    content_selector: str | None = None
    next_page_selector: str | None = None
    title_selector: str | None = None
    toc_selector: str | None = None
    toc_url_pattern: str | None = None
    chapter_url_pattern: str | None = None
    encoding: str | None = None
    use_browser: bool = False
    browser_wait_time: int = 5000
    notes: str | None = None
    aliases: list[str] = []


class ScraperSettings(BaseModel):
    request_delay_seconds: float = 1.5
    max_retries: int = 3
    user_agent: str = "Mozilla/5.0 (compatible; personal audiobook project)"
    default_encoding: str = "utf-8"
    sites: dict[str, SiteProfile] = {}
