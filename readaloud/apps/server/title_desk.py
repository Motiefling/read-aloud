"""Hands out titles that still need English, beside the chapters a worker gets anyway.

They aren't jobs: a lost title costs nothing and is simply found again. The database is searched once after a
start and then hourly; a chapter whose translation just arrived is added directly. A title the model couldn't
translate is left alone until the next start."""

from __future__ import annotations

import threading
import time
from dataclasses import replace
from typing import Callable

from ...base.ids import content_hash, new_id
from ...base.vocab import Stage
from ...contracts.v1 import Block, Lease, TitlesInput, TitlesResult
from ...core import titles as T
from ...core.glossary import change_text
from ...core.queue.inputs import pinned_terms
from ...core.rules.replacements import apply_pre_replacements

PER_LEASE = 40
SEARCH_EVERY_S = 3600
LANGUAGES = ("zh", "en")


class TitleDesk:
    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self.clock, self.lock = clock, threading.Lock()
        self.searched: float | None = None
        self.waiting: dict[tuple[str, str], None] = {}                 # ("section" | "work", id), in order
        self.out: dict[str, dict[str, tuple[str, str, int | None]]] = {}    # lease id -> block id -> (kind, title, number)
        self.unusable: set[tuple[str, str]] = set()

    def add(self, *items: tuple[str, str], first: bool = False) -> None:
        with self.lock:
            new = {i: None for i in items if i not in self.unusable}
            self.waiting = new | self.waiting if first else self.waiting | new

    def lease(self, d, *, knows_glossary: bool = True) -> Lease | None:
        if self.searched is None or self.clock() - self.searched >= SEARCH_EVERY_S:
            self.searched = self.clock()
            with d.store.reading() as s:
                works = [w for w in s.works.list_works() if self._pair(w)]
            self.add(*(("work", w.id) for w in works if T.needs_english(w.title, None)))
            for w in works:                       # a short session each: nobody waits for the whole search
                with d.store.reading() as s:
                    rows = s.works.translated_titles(w.id)
                self.add(*(("section", id) for id, title, english in rows if T.needs_english(title, english)))
        with self.lock:
            items = list(self.waiting)[:PER_LEASE]
            for i in items:
                del self.waiting[i]
        if not items:
            return None
        blocks, asked, glossary = [], {}, {}
        with d.store.reading() as s:
            for kind, id in items:
                section = s.works.section(id) if kind == "section" else None
                work = s.works.get_work(section.work_id if section else id)
                if work is None or not self._pair(work):
                    continue
                title, done = (section.title, section.title_translated) if section else (work.title, None)
                if not T.needs_english(title, done):
                    continue
                number, text = T.split(title) if section else (None, title)
                asked[id] = (kind, title, number)
                rules = [(r.find_text, r.replace_text) for r in s.rules.rules_for(Stage.TRANSLATE, work.id)]
                if knows_glossary:
                    glossary[id] = pinned_terms(rules)
                blocks.append(Block(id=id, text=(change_text if knows_glossary else apply_pre_replacements)(text, rules)))
        if not blocks:
            return None
        lease_id = f"titles-{new_id()}"
        with self.lock:
            self.out[lease_id] = asked
        return Lease(lease_id=lease_id, job_id=lease_id, stage="translate", work_id="", section_id="",
                     expires_at=d.clock.now(), input=TitlesInput(source_lang=LANGUAGES[0], target_lang=LANGUAGES[1], titles=blocks,
                                       glossary=glossary),
                     config=d.translate_config, config_hash=content_hash(d.translate_config))

    @staticmethod
    def _pair(work) -> bool:
        return work.source_lang.startswith(LANGUAGES[0]) and work.target_lang == LANGUAGES[1]

    def owns(self, lease_id: str) -> bool:
        return lease_id.startswith("titles-")

    def record(self, d, msg) -> None:
        """A failure needs nothing: its titles are found again at the next search."""
        with self.lock:
            asked = self.out.pop(msg.lease_id, {})
        if not isinstance(msg, TitlesResult):
            return
        english = {b.id: b.text.strip() for b in msg.titles}
        with d.store.session() as s:
            for id, (kind, title, number) in asked.items():
                text = english.get(id, "")
                if text and not T.usable(text) or not text and T.split(title)[1]:
                    self.unusable.add((kind, id))
                    continue
                if kind == "section":
                    section = s.works.section(id)
                    if section is not None and section.title == title \
                            and T.needs_english(title, section.title_translated):            # nobody changed it meanwhile
                        s.works.set_translated_title(id, T.join(number, text))
                else:
                    work = s.works.get_work(id)
                    if work is not None and work.title == title and text:
                        s.works.save_work(replace(work, title=text, original_title=work.original_title or title, updated_at=d.now()))
