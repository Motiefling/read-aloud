"""Adding only some pages or chapters of a file: the rest never enters the queue."""

import pytest

from tests.unit.documents.made_up_books import novel

from .test_uploads import PORT, _add, _sections, _work, api  # noqa: F401


def _part(api, data, code=200, **part):
    r = api.post("/api/v2/uploads", params={"name": "x.pdf", **part}, content=data, headers=PORT)
    assert r.status_code == code, r.text
    return r.json()


def _look(api, data):
    r = api.post("/api/v2/uploads/contents", params={"name": "x.pdf"}, content=data, headers=PORT)
    assert r.status_code == 200, r.text
    return r.json()


def _jobs(api, id):
    with api.deps.store.reading() as s:
        return sum(len(s.queue.active_jobs(x.id)) for x in s.works.sections(id))


def test_chapters_of_a_novel(api):
    data = novel(5)
    found = _look(api, data)
    assert (found["title"], found["pages"], [c["number"] for c in found["chapters"]]) == ("The Lantern", None, [1, 2, 3, 4, 5])
    assert not any(w["title"] == "The Lantern" for w in api.get("/api/v2/works", headers=PORT).json())
    id = _part(api, data, chapters="2, 4-5")["work_id"]
    assert _work(api, id)["title"] == "The Lantern, chapters 2 and 4–5"
    assert [(s["ordinal"], s["number"], s["title"]) for s in _sections(api, id)] == [
        (1, 2, "Chapter 2"), (2, 4, "Chapter 4"), (3, 5, "Chapter 5")]
    assert _jobs(api, id) == 3
    assert _part(api, data, chapters="4,5,2") == {"work_id": id, "known": True}
    whole = _part(api, data, chapters="1-5")
    assert whole["work_id"] != id and _add(api, data) == {"work_id": whole["work_id"], "known": True}


def test_a_file_that_was_looked_into_is_not_read_again(api, monkeypatch):
    epub = next(r for r in api.deps.document_readers if r.id == "epub")
    read, real = [], type(epub).read
    monkeypatch.setattr(type(epub), "read", lambda self, data: read.append(1) or real(self, data))
    data = novel(5)
    _look(api, data)
    _part(api, data, chapters="2")
    assert len(read) == 1 and api.deps.looked_into is None
    _look(api, data)
    other = _part(api, novel(4), chapters="2")["work_id"]
    assert len(read) == 3 and len(_sections(api, other)) == 1


def test_what_cant_be_chosen(api):
    data = novel(3)
    assert "no pages of its own" in _part(api, data, pages="1", code=422)["detail"]
    assert "this file has 3 chapters" in _part(api, data, chapters="9", code=422)["detail"]
    assert "not both" in _part(api, data, chapters="1", pages="1", code=422)["detail"]


def test_pages_of_a_pdf_keep_the_titles_of_the_book(api):
    pytest.importorskip("pymupdf")
    from tests.unit.documents.made_up_pdfs import paper
    outline = [[1, f"Column 1 of page {n}", n] for n in (1, 3, 5, 7)]
    data = paper(pages=60, cols=1, outline=outline + [[1, f"Column 1 of page {n}", n] for n in range(9, 60, 2)])
    found = _look(api, data)
    assert found["pages"] == 60 and len(found["chapters"]) > 20
    id = _part(api, data, pages="4-6")["work_id"]
    assert _work(api, id)["title"] == "On Keeping Lanterns, pages 4–6"
    assert [s["title"] for s in _sections(api, id)] == ["Column 1 of page 3", "Column 1 of page 5"]
    first = _sections(api, id)[0]["id"]
    text = str(api.get(f"/api/v2/sections/{first}/text", headers=PORT).json())
    assert "of page 4 begins" in text and "of page 3 begins" not in text and "of page 5 begins" not in text
