"""Fetching pages for the site adapters: plain HTTP (httpx) or a headless browser (Playwright)
for sites behind a bot challenge (capability ``needs_browser``). ``Recording`` saves every
page it fetches, to build test fixtures (kept out of git: novel text)."""

from __future__ import annotations

import hashlib
import re
from pathlib import Path


class HttpFetcher:
    def __init__(self, user_agent: str, encoding: str | None = None, timeout_s: float = 30.0) -> None:
        import httpx
        self.encoding = encoding
        self.client = httpx.AsyncClient(headers={"User-Agent": user_agent}, follow_redirects=True, timeout=timeout_s)

    async def get(self, url: str, referer: str | None = None) -> str:
        r = await self.client.get(url, headers={"Referer": referer} if referer else None)
        r.raise_for_status()
        if self.encoding:
            return r.content.decode(self.encoding, errors="replace")
        return r.text

    async def get_bytes(self, url: str) -> bytes:
        r = await self.client.get(url)
        r.raise_for_status()
        return r.content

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

    async def get_bytes(self, url: str) -> bytes:
        """With the browser's cookies, so a bot check passed on a page counts for its pictures."""
        r = await (await self._ensure()).context.request.get(url, timeout=30000)
        if not r.ok:
            raise RuntimeError(f"{url} answered {r.status}")
        return await r.body()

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

    async def get_bytes(self, url: str) -> bytes:
        return await self.inner.get_bytes(url)

    async def close(self) -> None:
        await self.inner.close()
