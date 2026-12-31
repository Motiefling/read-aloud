"""A scan goes on the shelf at once and gets its chapters when its pages have been read."""

import threading
import time
from dataclasses import replace

import pytest

pytest.importorskip("pymupdf")

from readaloud.adapters.documents.pdf import pictures                                # noqa: E402
from readaloud.adapters.documents.pdf.reader import PdfReader                        # noqa: E402
from readaloud.base.config import PdfSettings                                        # noqa: E402
from readaloud.core.ports.document import DocumentError, DocumentSection, Stopped    # noqa: E402
from tests.unit.documents.made_up_pdfs import paper, scan                            # noqa: E402

from .test_upload_part import _look, _part                                           # noqa: E402
from .test_uploads import PORT, _sections, _work, api                                # noqa: E402, F401


class SlowReader(PdfReader):
    """Recognizes made-up text, a page whenever the test says so."""
    reads_pictures = True

    def __init__(self):
        super().__init__(PdfSettings(), 60_000)
        self.go, self.asked, self.fails = threading.Semaphore(0), [], False

    def recognize(self, data, pages, progress, stop):
        self.asked.append(pages)
        numbers = sorted(pages) if pages else range(1, self.count_pages(data) + 1)
        for i, _ in enumerate(numbers):
            progress(i, len(numbers))
            while not self.go.acquire(timeout=0.02):
                if stop.is_set():
                    raise Stopped()
        if self.fails:
            raise DocumentError("nothing seen")
        return replace(self.about, sections=(DocumentSection(tuple(f"The text of page {n} is about the lantern." for n in numbers)),))

    @property
    def about(self):
        from readaloud.core.ports.document import Document
        return Document(sections=(), page_count=3)


@pytest.fixture
def reader(api):
    r = SlowReader()
    api.deps.document_readers = tuple(r if isinstance(x, PdfReader) else x for x in api.deps.document_readers)
    yield r
    api.deps.scans.stop()


def _until(true):
    deadline = time.monotonic() + 10
    while not true():
        assert time.monotonic() < deadline
        time.sleep(0.02)


def test_it_is_read_page_by_page_and_then_narrated(api, reader):
    data = scan(paper(pages=3))
    found = _look(api, data)
    assert (found["scan"], found["pages"], found["chapters"]) == (True, 3, [])
    added = _part(api, data)
    assert (added["known"], added["scan_pages"]) == (False, 3)
    id = added["work_id"]
    _until(lambda: _work(api, id)["reading"] == {"done": 0, "of": 3})
    reader.go.release()
    _until(lambda: _work(api, id)["reading"] == {"done": 1, "of": 3})
    assert (_work(api, id)["acquire_state"], _work(api, id)["sections"], _work(api, id)["entry"] is not None) == ("pending", 0, True)
    [queued] = [q for q in api.get("/api/v2/queue", headers=PORT).json() if q["work_id"] == id]
    assert (queued["kind"], queued["acquire_state"], queued["reading"]) == ("upload_pdf", "pending", {"done": 1, "of": 3})
    [mine] = [e for e in api.get("/api/v2/library", headers=PORT).json() if e["work_id"] == id]
    assert mine["kind"] == "upload_pdf"
    assert _part(api, data)["known"]
    reader.go.release(2)
    _until(lambda: _work(api, id)["acquire_state"] == "done")
    assert _work(api, id)["reading"] is None and len(reader.asked) == 1
    [section] = _sections(api, id)
    with api.deps.store.reading() as s:
        assert [j.stage.value for j in s.queue.active_jobs(section["id"])] == ["render"]


def test_only_some_pages(api, reader):
    data = scan(paper(pages=3))
    assert "Choose pages" in _part(api, data, chapters="1", code=422)["detail"]
    added = _part(api, data, pages="2-")
    assert added["scan_pages"] == 2 and _work(api, added["work_id"])["title"] == "x, pages 2–3"
    reader.go.release(2)
    _until(lambda: _work(api, added["work_id"])["sections"] == 1)
    assert reader.asked == [frozenset({2, 3})]


def test_a_restart_begins_again(api, reader):
    id = _part(api, scan(paper(pages=3)))["work_id"]
    _until(lambda: _work(api, id)["reading"])
    api.deps.scans.stop()
    assert (_work(api, id)["acquire_state"], _work(api, id)["reading"]) == ("pending", None)
    api.deps.scans = type(api.deps.scans)()
    reader.go.release(3)
    api.deps.scans.resume(api.deps)
    _until(lambda: _work(api, id)["acquire_state"] == "done")


def test_one_that_fails_can_be_added_again(api, reader):
    data = scan(paper(pages=3))
    reader.fails = True
    reader.go.release(3)
    id = _part(api, data)["work_id"]
    _until(lambda: _work(api, id)["acquire_state"] == "failed")
    reader.fails = False
    reader.go.release(3)
    assert _part(api, data) == {"work_id": id, "known": True}
    _until(lambda: _work(api, id)["sections"] == 1)


def test_without_the_language_data_it_is_refused(api, monkeypatch):
    monkeypatch.setattr(pictures, "_PLACES", ())
    assert "isn’t set up to read scans" in _part(api, scan(paper(pages=1)), code=422)["detail"]
