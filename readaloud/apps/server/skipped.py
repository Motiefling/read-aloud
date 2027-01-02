"""Chapters before the one somebody starts at (DESIGN_LOG D49): listed without being fetched, and fetched when somebody
asks for them. They are sections like all others, so numbers, notes and progress stay as they are once they arrive."""

from __future__ import annotations

import json
import logging
import time
from typing import Awaitable, Callable

from ...base.ids import content_hash
from ...base.models import Work
from ...base.vocab import FailureKind, Pool, Stage
from ...core import titles
from ...core.part import part_of
from ...core.ports.source import SiteBusy, Source, SourceError, SourceRefused, TocEntry
from ...core.queue.service import LeaseProblem, QueueService
from ...core.sources.start_at import start_index
from .ahead import placed_again, rest_first
from .chapter_store import ACQUIRE_VERSION, add_chapter, store_page
from .deps import ServerDeps

log = logging.getLogger(__name__)
HIDDEN = "skipped_hidden"           # the user setting with the works whose skipped chapters they don't want to see


# ---------------- listing them ----------------
async def list_before(d: ServerDeps, source: Source, work: Work, start: str, number: int, pause: Callable[[], Awaitable[None]]) -> str | None:
    """Stores the chapters before this one and returns where it is. From the site's chapter list, or without one by
    following "next chapter" from the beginning, which keeps only the titles and goes on where it was after a restart."""
    with d.store.reading() as s:
        last = s.works.last_section(work.id)
    entries = await _listed(source, start) if source.capabilities.has_toc and last is None else []
    await pause()
    if entries:
        at = start_index([e.title for e in entries], number)
        url = entries[at].url
        with d.store.session() as s:
            for e in entries[:at]:
                add_chapter(s, work, e.title, e.url, d.now())
            _begin(s, d, work, url)
        return url
    place = (last.number or 0) + 1 if last else 1
    url = await source.next_chapter_url(last.source_ref) if last else await source.first_chapter_url(start)
    while url and place < number:
        await pause()
        page = await source.fetch_chapter(url)
        if titles.split(page.title)[0] == number or page.next_url is None:       # past the end: the last one, as in a list
            break
        with d.store.session() as s:
            add_chapter(s, work, page.title, page.url, d.now())
        url, place = page.next_url, place + 1
    with d.store.session() as s:
        _begin(s, d, work, url)
    return url


async def _listed(source: Source, start: str) -> list[TocEntry]:
    """Each chapter once: where a site also shows some above its list, that isn't their place."""
    try:
        entries = await source.table_of_contents(start)
    except (SiteBusy, SourceRefused):
        raise
    except SourceError as e:
        log.info("no chapter list for %s: %s", start, e)
        return []
    return list({e.url: e for e in reversed(entries)}.values())[::-1]


def _begin(s, d: ServerDeps, work: Work, url: str | None) -> None:
    s.acquire.listed(work.id, url, d.now())
    placed_again(s, d, work.id, d.now())


# ---------------- getting them after all ----------------
def ask_for(s, d: ServerDeps, uid: str, work: Work, now: str, chapters: str | None = None,
            section_id: str | None = None) -> int:
    """Queues skipped chapters ("1-25" by the numbers people see, all of them, or the one section) and returns how many. As many as the listener keeps ready go
    before everything else; the others follow when somebody gets near them, or with the rest of a book made whole."""
    from .routes.compat.common import ensure_queued      # it imports what imports this

    numbering = s.works.numbering([work.id])[work.id]
    there = [(x, numbering.shown(x.number).number) for x in s.works.skipped(work.id, uid) if section_id in (None, x.id)]
    part = part_of("chapter", chapters, max(n for _, n in there), "book") if chapters and there and not section_id else None
    wanted = [x for x, n in there if part is None or n in part.numbers]
    if not wanted:
        return 0
    s.library.ensure_user(uid, now)
    s.library.add_entry(uid, work.id, now)
    rest_first(s, d, uid, work.id, now)
    ensure_queued(s, d, work.id, now)
    s.queue.set_paused(work.id, False, now)
    mine = next((p for p in s.queue.plans(work.id) if p.user_id == uid), None)
    first = (mine.keep if mine else None) or d.ready_ahead
    for i, x in enumerate(wanted):
        ask(s, x, now, asked=i < first)
    return len(wanted)


def ask(s, section, now: str, *, asked: bool) -> None:
    s.queue.enqueue(section.id, Stage.ACQUIRE, now, input_hash=content_hash(section.source_ref),
                    config_hash=content_hash(ACQUIRE_VERSION), priority_hint=int(asked))


class Filler:
    """Fetches the chapters asked for, one at a time, in the acquire pool."""

    def __init__(self, d: ServerDeps, source_for: Callable[[str], Source], clock: Callable[[], float] = time.monotonic) -> None:
        self.d, self.source_for, self.clock = d, source_for, clock
        self.rests_until = 0.0                           # after a site was busy
        self.source: Source | None = None

    def _queue(self, s) -> QueueService:
        return QueueService(s.queue, self.d.clock, lease_seconds=self.d.lease_seconds, max_attempts=self.d.max_attempts)

    async def fill_one(self) -> bool | None:
        """False: nothing is waiting, or a site is busy. None: it couldn't be fetched."""
        d = self.d
        if self.clock() < self.rests_until:
            return False
        with d.store.reading() as s:
            waiting = self._queue(s).anything_to_lease(Pool.ACQUIRE)
        if not waiting:
            await self.close()
            return False
        with d.store.session() as s:
            grants = self._queue(s).lease(Pool.ACQUIRE, "server", 1)
            section = s.works.section(grants[0].candidate.section_id) if grants else None
            work = s.works.get_work(section.work_id) if section else None
        if work is None:
            return False
        lease, hint = grants[0].lease_id, grants[0].candidate.priority_hint
        try:
            page = await (await self._source(section.source_ref)).fetch_chapter(section.source_ref)
            with d.store.session() as s:
                self._queue(s).complete(lease)
                store_page(s, d, work, section, page, d.now(), priority_hint=hint)
            d.wake()
        except LeaseProblem:                             # taken out of the queue meanwhile
            return True
        except SiteBusy as e:
            self.rests_until = self.clock() + e.retry_after_s
            with d.store.session() as s:
                self._queue(s).give_back([lease])
            await self.close()
            return False
        except Exception as e:
            kind = FailureKind.PERMANENT if isinstance(e, SourceRefused) else FailureKind.RETRYABLE
            log.warning("chapter %s of %s failed: %s", section.number, work.id, e)
            with d.store.session() as s:
                try:
                    self._queue(s).fail(lease, kind, f"{type(e).__name__}: {e}")
                except LeaseProblem:
                    pass
            return None
        return True

    async def _source(self, url: str) -> Source:
        if self.source is None or not self.source.matches(url):
            await self.close()
            self.source = self.source_for(url)
        return self.source

    async def close(self) -> None:
        source, self.source = self.source, None
        if source is not None:
            await source.close()


# ---------------- showing them ----------------
def _hidden(s, uid: str) -> list[str]:
    return json.loads(s.library.settings(uid).get(HIDDEN, "[]"))


def state(s, uid: str, work_id: str) -> dict:
    return {"count": len(s.works.skipped(work_id, uid)), "hidden": work_id in _hidden(s, uid)}


def hide(s, uid: str, work_id: str, hidden: bool, now: str) -> None:
    s.library.ensure_user(uid, now)
    others = [x for x in _hidden(s, uid) if x != work_id]
    s.library.set_setting(uid, HIDDEN, json.dumps([*others, work_id] if hidden else others), now)
