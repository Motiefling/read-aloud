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
"""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import replace
from typing import Callable

from ...base.ids import content_hash, new_id
from ...base.models import Section, SectionDoc, StageRecord, TextLayer
from ...base.vocab import AcquireState, Stage, StageState
from ...core.ports.document import DocumentSection
from ...core.ports.source import SiteBusy, Source, SourceError, SourceRefused
from ...core.stages import normalize
from ...core.stages.validate import gate_source
from ...core.uploads import parts
from .book_info import fill_in, incomplete
from .deps import ServerDeps
from .narration import queue_render, speech_rules

log = logging.getLogger(__name__)
ACQUIRE_VERSION = "acquire/1"
MAX_FAILURES = 3
MAX_RESTS = 12           # in a row, of a minute or more, each twice as long as the one before
LONGEST_REST_S = 3600    # so a busy site has about seven hours to come back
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
        self.to_complete: list[tuple[str, str]] | None = None      # not looked up yet

    async def run_forever(self) -> None:
        while not self.stopping:
            try:
                did = await self.run_once() or await self.complete_one()
            except Exception:
                log.exception("acquire pool error")
                did = False
            if not did:
                try:
                    await asyncio.wait_for(self.wakeup.wait(), self.idle_s)
                except asyncio.TimeoutError:
                    pass
                self.wakeup.clear()

    async def run_once(self) -> bool:
        with self.d.store.session() as s:
            req = s.acquire.next_pending([w for w, (until, *_) in self.resting.items() if until > self.clock()])
        if req is None:
            return False
        try:
            await self._run(req)
            self.resting.pop(req.work_id, None)
        except SourceRefused as e:
            log.info("%s can't be had: %s", req.work_id, e)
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
        wait = max(e.retry_after_s, min(e.retry_after_s * 2 ** (times - 1), LONGEST_REST_S)) if e.asked else e.retry_after_s
        self.resting[req.work_id] = (self.clock() + wait, times, fetched)
        log.info("%s waits %.0f s: %s", req.work_id, wait, e)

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
        start = req.start_url or (sources[0].added_url if sources else None)
        source = self.source_for(start or (last.source_ref if last else ""))
        try:
            if await fill_in(self.d, source, work.id):
                await self.sleep(self.delay_s)
            with self.d.store.reading() as s:
                work = s.works.get_work(work.id) or work          # its page may have said which language it is in
            if last is None:
                url = await source.first_chapter_url(start)
            elif req.start_url and source.is_chapter_url(req.start_url):   # "add chapters from this URL"
                url = req.start_url
            elif not last.source_ref:
                with self.d.store.session() as s:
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
            with self.d.store.session() as s:
                self._finish(s, req, "done")
            self.d.wake()
        finally:
            await source.close()

    def _store(self, s, work, page) -> None:
        """One chapter of the site. A very long one is cut into parts, like a file's: each is one audio file."""
        lines = tuple(line for line in page.text.splitlines() if line.strip())
        cut = parts(DocumentSection(lines, page.title), self.d.uploads.max_chapter_chars)
        for part in cut if len(cut) > 1 else [None]:
            self._store_section(s, work, page if part is None else replace(page, title=part.title, text="\n".join(part.paragraphs)))

    def _store_section(self, s, work, page) -> None:
        now = self.d.now()
        last = s.works.last_section(work.id)
        ordinal = s.works.next_ordinal(work.id)
        sec = Section(id=new_id(), work_id=work.id, ordinal=ordinal, created_at=now,
                      number=(last.number or 0) + 1 if last else 1, title=page.title, source_ref=page.url)
        s.works.add_section(sec)
        blocks = normalize.blocks_from_text(page.text, ordinal)
        doc = SectionDoc(work_id=work.id, section_id=sec.id, source=TextLayer(lang=work.source_lang, blocks=blocks),
                         meta={"from": "acquire", "url": page.url})
        speech_hash = None
        if work.needs_translation:
            self.d.files.write_doc(doc)
        else:
            outcome, records = gate_source(self.d.files, doc, speech_rules(s, work.id), now, cfg=self.d.validation)
            if not outcome.passed:
                raise SourceRefused("A word fix for all books puts Chinese or pinyin into this one, which can’t be narrated.")
            speech_hash = outcome.speech_hash
        key = self.d.files.doc_key(work.id, sec.id)
        raw_hash = content_hash(page.text)
        blocks_hash = content_hash([[b.id, b.text] for b in blocks])
        s.works.record_stage(StageRecord(section_id=sec.id, stage=Stage.ACQUIRE, state=StageState.DONE,
                                         input_hash=content_hash(page.url), config_hash=content_hash(ACQUIRE_VERSION),
                                         output_hash=raw_hash, output_key=key, updated_at=now,
                                         detail={"url": page.url, "next_url": page.next_url, "chars": len(page.text)}))
        s.works.record_stage(StageRecord(section_id=sec.id, stage=Stage.NORMALIZE, state=StageState.DONE,
                                         input_hash=raw_hash, config_hash=content_hash(normalize.VERSION),
                                         output_hash=blocks_hash, output_key=key, updated_at=now,
                                         detail={"blocks": len(blocks)}))
        if speech_hash is not None:
            for r in records:
                s.works.record_stage(r)
        st = s.compat.state(work.id)
        from .routes.compat.common import CompatWorkState
        s.compat.save_state(CompatWorkState(work.id, st.total_chapters + 1, st.processed_chapters, st.queue_activity))
        if s.queue.entry(work.id) is None:
            return
        if speech_hash is not None:
            queue_render(s, self.d, work, sec, speech_hash, now)
        else:
            s.queue.enqueue(sec.id, Stage.TRANSLATE, now, input_hash=blocks_hash, config_hash=content_hash(ACQUIRE_VERSION))
