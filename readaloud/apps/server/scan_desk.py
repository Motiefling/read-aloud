"""Scans waiting to be read (DESIGN_LOG D41). A scan is on the shelf at once, without chapters; one after the other they
are read here, in a thread, by a process of the document reader. What still has to be read is known from the works
themselves (an upload that isn't ``done``) and a note beside the file, so a restart starts the unfinished one over."""

from __future__ import annotations

import json
import logging
import threading
from collections import deque
from dataclasses import replace

from ...base.vocab import AcquireState
from ...core.ports.document import DocumentError, Stopped
from ...core.uploads import chapters_of, language_of
from .book_chapters import record_chapters, store_chapter
from .narration import speech_rules

log = logging.getLogger(__name__)


class ScanDesk:
    def __init__(self) -> None:
        self.progress: dict[str, tuple[int, int]] = {}       # work id -> pages done and to do
        self._waiting: deque[str] = deque()
        self._thread: threading.Thread | None = None
        self._lock = threading.Lock()
        self._stop = threading.Event()

    @staticmethod
    def note(d, work_id: str, pages: tuple[int, ...] | None) -> str:
        """Which pages are wanted, for after a restart. Returns the key of the note."""
        key = d.files.upload_key(work_id, ".json")
        d.files.write_bytes(key, json.dumps({"pages": pages}).encode())
        return key

    def add(self, d, work_id: str) -> None:
        with self._lock:
            if work_id not in self._waiting and work_id not in self.progress:
                self._waiting.append(work_id)
            if self._thread is None:
                self._thread = threading.Thread(target=self._work, args=(d,), name="scans", daemon=True)
                self._thread.start()

    def again(self, d, work_id: str) -> None:
        if d.files.exists(d.files.upload_key(work_id, ".json")):
            self._set_state(d, work_id, AcquireState.PENDING)
            self.add(d, work_id)

    def resume(self, d) -> None:
        with d.store.reading() as s:
            waiting = [w.id for w in s.works.list_works() if w.kind.is_upload
                       and w.acquire_state is AcquireState.PENDING]
        for work_id in waiting:
            self.add(d, work_id)

    def stop(self) -> None:
        self._stop.set()
        if (thread := self._thread) is not None:
            thread.join(5)

    def _work(self, d) -> None:
        while True:
            with self._lock:
                if self._stop.is_set() or not self._waiting:
                    self._thread = None
                    return
                work_id = self._waiting.popleft()
                self.progress[work_id] = (0, 0)
            try:
                self._read(d, work_id)
            except Stopped:
                pass                                         # the next start goes on with it
            except Exception as e:
                log.warning("scan %s not read: %s", work_id, e, exc_info=not isinstance(e, DocumentError))
                try:
                    self._set_state(d, work_id, AcquireState.FAILED)
                except Exception:
                    log.exception("scan %s", work_id)
            finally:
                self.progress.pop(work_id, None)

    @staticmethod
    def _set_state(d, work_id: str, state: AcquireState) -> None:
        with d.store.session() as s:
            s.works.save_work(replace(s.works.get_work(work_id), acquire_state=state, updated_at=d.now()))

    def _read(self, d, work_id: str) -> None:
        with d.store.reading() as s:
            work, rules = s.works.get_work(work_id), speech_rules(s, work_id)
        if work is None or work.removed_at is not None:
            return
        reader = next(r for r in d.document_readers if r.kind is work.kind)
        data = d.files.read_bytes(d.files.upload_key(work_id, reader.extensions[0]))
        pages = json.loads(d.files.read_text(d.files.upload_key(work_id, ".json")))["pages"]

        def progress(done: int, of: int) -> None:
            self.progress[work_id] = (done, of)
        doc = reader.recognize(data, frozenset(pages) if pages else None, progress, self._stop)
        work = replace(work, source_lang=language_of(doc, d.uploads.languages))
        now = d.now()
        stored = [store_chapter(d, work, reader, i, i, c, rules, now)
                  for i, c in enumerate(chapters_of(doc, d.uploads.max_chapter_chars), 1)]
        with d.store.session() as s:
            work = replace(s.works.get_work(work_id), source_lang=work.source_lang, acquire_state=AcquireState.DONE, updated_at=now)
            s.works.save_work(work)                          # its title may have been changed meanwhile
            record_chapters(s, d, work, stored, now)
        d.wake()
