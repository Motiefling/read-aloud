"""The acquire pool (step 9): fetches chapters into the store, in the server process.

Works through ``acquire_requests`` one work at a time. Per chapter: fetch through the site's
``Source`` adapter, write the section JSON (source layer, normalized into blocks), record
acquire + normalize, queue translation if the work is in the queue, count down the request;
each chapter is its own transaction, so a restart resumes where it stopped and nothing is ever
deleted (bug 17). Waits ``request_delay_seconds`` between requests to the site.

A book without a title, original title, cover or genre first gets them from its page (``book_info``). Books that are
still missing one are asked about once more after each server start, when nothing else waits.

Decision B: a work that already has chapters continues from its last chapter's "next" link
(only that page is fetched again, for the link); a URL that is already a section ends the run.

A request that starts at a chapter number first lists the chapters before it (``skipped``). Those of them that somebody
asks for later are jobs, done one at a time between the chapters of the requests.
"""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import replace
from typing import Callable

from ...base.vocab import AcquireState
from ...core.ports.document import DocumentSection
from ...core.ports.source import SiteBusy, Source, SourceError, SourceRefused
from ...core.uploads import parts
from .book_info import fill_in, incomplete
from .chapter_store import add_chapter, store_page
from .deps import ServerDeps
from .skipped import Filler, list_before

log = logging.getLogger(__name__)
MAX_FAILURES = 3
MAX_RESTS = 12           # in a row: each is twice as long as the one before (``sources/pace.py``), so a busy site has hours
WAITING = "The site is busy. This goes on by itself."
GAVE_UP = "The site has been busy for hours. Try again later."


class AcquirePool:
    def __init__(self, d: ServerDeps, source_for: Callable[[str], Source], *, delay_s: float = 1.5,
                 idle_s: float = 10.0, sleep=asyncio.sleep, clock=time.monotonic) -> None:
        self.d, self.source_for, self.delay_s, self.idle_s, self.sleep = d, source_for, delay_s, idle_s, sleep
        self.clock = clock
        self.resting: dict[str, tuple[float, int, int]] = {}       # work id -> (until when its site is left alone, rests in a row, chapters so far)
        self.wakeup = asyncio.Event()
        self.stopping = False
        self.filler = Filler(d, source_for, clock)
        self.to_complete: list[tuple[str, str]] | None = None      # not looked up yet

    async def run_forever(self) -> None:
        try:
            while not self.stopping:
                try:
                    did = await self.run_once() or await self.fill_one() or await self.complete_one()
                except Exception:
                    log.exception("acquire pool error")
                    did = False
                if not did:
                    try:
                        await asyncio.wait_for(self.wakeup.wait(), self.idle_s)
                    except asyncio.TimeoutError:
                        pass
                    self.wakeup.clear()
        finally:
            await self.filler.close()

    async def run_once(self) -> bool:
        with self.d.store.session() as s:
            req = s.acquire.next_pending([w for w, (until, *_) in self.resting.items() if until > self.clock()])
        if req is None:
            return False
        try:
            await self._run(req)
            self.resting.pop(req.work_id, None)
        except SourceRefused as e:
            log.warning("%s can't be had: %s", req.work_id, e)
            self.resting.pop(req.work_id, None)
            with self.d.store.session() as s:
                self._finish(s, req, "failed", str(e), refused=True)
        except SiteBusy as e:
            self._rest(req, e)
        except Exception as e:
            log.warning("acquire for %s failed: %s", req.work_id, e)
            with self.d.store.session() as s:
                n = s.acquire.failed_attempt(req.work_id, f"{type(e).__name__}: {e}", self.d.now())
                if n >= MAX_FAILURES:
                    self._finish(s, req, "failed", str(e))
            await self.sleep(self.delay_s * 4)
        return True

    def _rest(self, req, e: SiteBusy) -> None:
        """Not a failed attempt: the other books go on meanwhile."""
        _, times, before = self.resting.get(req.work_id, (0.0, 0, 0))
        with self.d.store.session() as s:
            fetched = s.acquire.get(req.work_id).fetched
            times = (times if fetched == before else 0) + e.asked
            if times > MAX_RESTS:
                self.resting.pop(req.work_id, None)
                self._finish(s, req, "failed", GAVE_UP, refused=True)
                return
            s.acquire.waits(req.work_id, WAITING)
        self.resting[req.work_id] = (self.clock() + e.retry_after_s, times, fetched)
        log.warning("%s waits %.0f s: %s", req.work_id, e.retry_after_s, e)

    async def fill_one(self) -> bool:
        """One skipped chapter that somebody asked for."""
        did = await self.filler.fill_one()
        if did is not False:
            await self.sleep(self.delay_s if did else self.delay_s * 4)
        return did is not False

    async def complete_one(self) -> bool:
        """One book's missing title, original title, cover or genre; False when every such book has been tried."""
        if self.to_complete is None:
            self.to_complete = incomplete(self.d)
        if not self.to_complete:
            return False
        work_id, url = self.to_complete.pop()
        try:
            source = self.source_for(url)
        except Exception as e:                           # a site that isn't configured (any more)
            log.info("no book page for %s: %s", work_id, e)
            return True
        try:
            if await fill_in(self.d, source, work_id):
                await self.sleep(self.delay_s)
        except SourceError as e:
            log.info("no book page for %s: %s", work_id, e)
        finally:
            await source.close()
        return True

    def _finish(self, s, req, state: str, error: str | None = None, *, refused: bool = False) -> None:
        now = self.d.now()
        if refused:
            s.acquire.forget_failures(req.work_id)
        s.acquire.finish(req.work_id, state, now, error)
        work = s.works.get_work(req.work_id)
        if work is not None:
            s.works.save_work(replace(work, acquire_state=AcquireState.FAILED if state == "failed" else AcquireState.DONE,
                                      updated_at=now))
        if s.compat.state(req.work_id).queue_activity == "scraping":
            from .routes.compat.common import set_activity
            set_activity(s, req.work_id, None, now=now)
        if req.compat_job_id:
            got = s.acquire.get(req.work_id).fetched
            s.compat.update_job(req.compat_job_id, status="failed" if state == "failed" else "completed",
                                progress_percent=100, current_step=f"Scraped {got} chapters",
                                error_message=error, updated_at=now)

    async def _run(self, req) -> None:
        with self.d.store.session() as s:
            work = s.works.get_work(req.work_id)
            if work is None:
                s.acquire.finish(req.work_id, "failed", self.d.now(), "work removed")
                return
            sources = s.works.sources(work.id)
            last = s.works.last_section(work.id)
            known = {x.source_ref for x in s.works.sections(work.id) if x.source_ref}
            begun = last is not None and s.works.before_the_start(work.id) < last.ordinal
        start = req.start_url or (sources[0].added_url if sources else None)
        source = self.source_for(start or (last.source_ref if last else ""))
        try:
            if await fill_in(self.d, source, work.id, needed_only=req.work_id in self.resting):
                await self.sleep(self.delay_s)
            with self.d.store.reading() as s:
                work = s.works.get_work(work.id) or work          # its page may have said which language it is in
            if req.start_number and not begun:
                url = await list_before(self.d, source, work, start, req.start_number, lambda: self.sleep(self.delay_s))
            elif last is None:
                url = await source.first_chapter_url(start)
            elif req.start_url and not req.fetched and source.is_chapter_url(req.start_url):   # "add chapters from this URL"
                url = req.start_url
            elif not last.source_ref:
                with self.d.store.session() as s:
                    s.acquire.failed_attempt(req.work_id, "", self.d.now())       # no site's refusal
                    self._finish(s, req, "failed", "the last chapter has no source URL to continue from")
                return
            else:
                url = await source.next_chapter_url(last.source_ref)
                await self.sleep(self.delay_s)
            remaining = req.remaining
            while url and (remaining is None or remaining > 0):
                if url in known:                     # decision B: never fetch an existing chapter again
                    break
                page = await source.fetch_chapter(url)
                with self.d.store.session() as s:
                    self._store(s, work, page)
                    s.acquire.fetched_one(work.id, self.d.now())
                    if req.compat_job_id:
                        got = s.acquire.get(work.id).fetched
                        s.compat.update_job(req.compat_job_id, status="running", current_step=f"Scraped {got} chapters",
                                            updated_at=self.d.now())
                known.add(url)
                remaining = None if remaining is None else remaining - 1
                url = page.next_url
                if url:
                    await self.sleep(self.delay_s)
                    await self.fill_one()
            with self.d.store.session() as s:
                self._finish(s, req, "done")
            self.d.wake()
        finally:
            await source.close()

    def _store(self, s, work, page) -> None:
        """One chapter of the site. A very long one is cut into parts, like a file's: each is one audio file."""
        lines = tuple(line for line in page.text.splitlines() if line.strip())
        cut = parts(DocumentSection(lines, page.title), self.d.uploads.max_chapter_chars)
        now = self.d.now()
        for part in cut if len(cut) > 1 else [None]:
            one = page if part is None else replace(page, title=part.title, text="\n".join(part.paragraphs))
            store_page(s, self.d, work, add_chapter(s, work, one.title, one.url, now), one, now)
