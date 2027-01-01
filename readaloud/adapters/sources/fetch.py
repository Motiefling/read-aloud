"""Fetching pages for the site adapters: plain HTTP (httpx) or a headless browser (Playwright)
for sites behind a bot challenge (capability ``needs_browser``). ``Recording`` saves every
page it fetches, to build test fixtures (kept out of git: novel text)."""

from __future__ import annotations

import hashlib
import re
from pathlib import Path
from urllib.parse import urlsplit

from ...core.ports.source import SourceError
from .download import download
from .pace import Pace, asked_to_wait


class PageGone(SourceError):
    """404 or 410."""


class TurnedAway(SourceError):
    """403: the site doesn't want this program (or this page isn't for everybody)."""


class HttpFetcher:
    def __init__(self, user_agent: str, encoding: str | None = None, timeout_s: float = 30.0,
                 pace: Pace | None = None) -> None:
        import httpx
        self.encoding, self.pace, self.no_answer = encoding, pace or Pace(), httpx.TimeoutException
        self.bad_status, self.host = httpx.HTTPStatusError, None      # of the last page
        self.client = httpx.AsyncClient(headers={"User-Agent": user_agent}, follow_redirects=True, timeout=timeout_s)

    async def get(self, url: str, referer: str | None = None) -> str:
        await self.pace.turn()
        self.host = urlsplit(url).hostname
        try:
            r = await self.client.get(url, headers={"Referer": referer} if referer else None)
        except self.no_answer:
            raise self.pace.rest(asked_to_wait(None), "no answer") from None
        if r.status_code in (429, 503):
            raise self.pace.rest(asked_to_wait(r.headers.get("retry-after")), f"HTTP {r.status_code}")
        self.pace.answered()
        if r.status_code == 403:
            raise TurnedAway(f"HTTP 403 for {url}")
        if r.status_code in (404, 410):
            raise PageGone(f"HTTP {r.status_code} for {url}")
        r.raise_for_status()
        if self.encoding:
            return r.content.decode(self.encoding, errors="replace")
        return r.text

    async def get_bytes(self, url: str, max_bytes: int) -> bytes:
        if urlsplit(url).hostname != self.host:          # a picture kept elsewhere says nothing about the site
            return await download(self.client, url, max_bytes)
        await self.pace.turn()
        try:
            return await download(self.client, url, max_bytes)
        except (self.no_answer, TimeoutError):
            raise self.pace.rest(asked_to_wait(None), "no answer") from None
        except self.bad_status as e:
            if e.response.status_code not in (429, 503):
                raise
            raise self.pace.rest(asked_to_wait(e.response.headers.get("retry-after")), f"HTTP {e.response.status_code}") from None

    async def close(self) -> None:
        await self.client.aclose()


class BrowserFetcher:
    def __init__(self, user_agent: str, wait_ms: int = 5000) -> None:
        self.user_agent, self.wait_ms = user_agent, wait_ms
        self._pw = self._browser = self._page = None

    async def _ensure(self):
        if self._page is None:
            from playwright.async_api import async_playwright
            self._pw = await async_playwright().start()
            self._browser = await self._pw.chromium.launch(headless=True)
            ctx = await self._browser.new_context(user_agent=self.user_agent)
            self._page = await ctx.new_page()
        return self._page

    async def get(self, url: str, referer: str | None = None) -> str:
        page = await self._ensure()
        await page.goto(url, wait_until="domcontentloaded", timeout=30000, referer=referer)
        await page.wait_for_timeout(self.wait_ms)
        for attempt in range(4):            # a bot check may still be redirecting: let it land
            try:
                await page.wait_for_load_state("load", timeout=15000)
                return await page.content()
            except Exception as e:
                if "navigating" not in str(e) or attempt == 3:
                    raise
                await page.wait_for_timeout(2000)
        raise RuntimeError("unreachable")

    async def get_bytes(self, url: str, max_bytes: int) -> bytes:
        """With the browser's cookies for that address, so a bot check passed on a page counts for its pictures.
        Not through the browser itself, which would load the whole file before its size is known."""
        import httpx
        cookies = await (await self._ensure()).context.cookies(url)
        async with httpx.AsyncClient(headers={"User-Agent": self.user_agent}, timeout=30.0) as client:
            return await download(client, url, max_bytes, cookies={c["name"]: c["value"] for c in cookies})

    async def close(self) -> None:
        if self._browser:
            await self._browser.close()
        if self._pw:
            await self._pw.stop()
        self._pw = self._browser = self._page = None


def fixture_name(url: str) -> str:
    slug = re.sub(r"[^a-z0-9]+", "_", url.lower().split("://", 1)[-1])[:80]
    return f"{slug}_{hashlib.sha1(url.encode()).hexdigest()[:8]}.html"


class Recording:
    """Wraps a fetcher and writes each page to ``folder`` (with its URL in an index)."""

    def __init__(self, inner, folder: Path) -> None:
        self.inner, self.folder = inner, folder
        folder.mkdir(parents=True, exist_ok=True)

    async def get(self, url: str, **kw) -> str:
        html = await self.inner.get(url, **kw)
        name = fixture_name(url)
        (self.folder / name).write_text(html, encoding="utf-8")
        with open(self.folder / "index.tsv", "a", encoding="utf-8") as f:
            f.write(f"{name}\t{url}\n")
        return html

    async def get_bytes(self, url: str, max_bytes: int) -> bytes:
        return await self.inner.get_bytes(url, max_bytes)

    async def close(self) -> None:
        await self.inner.close()
