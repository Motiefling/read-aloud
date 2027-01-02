"""Chapters somebody takes out of their own copy of a book (D56), through the real server with a made-up site."""

import pytest

from readaloud.base.vocab import Pool, Stage

from .test_acquire_pool import ALAN, PORT
from .test_skipped import _add, _drain, _jobs, _sections, _work, world  # noqa: F401


@pytest.fixture
def book(world):  # noqa: F811
    id = _add(world, None, chapters=6)
    _drain(world)
    return id


def _ids(api, id, *numbers, who=ALAN):
    found = api.get(f"/api/v2/works/{id}/sections", headers=who).json()["sections"]
    return [x["id"] for x in found if x["number"] in numbers]


def _change(api, id, who=ALAN, code=200, **changes):
    r = api.patch(f"/api/v2/works/{id}/removed", json=changes, headers=who)
    assert r.status_code == code, r.text
    return r.json()


def _numbers(api, id, who=ALAN):
    page = api.get(f"/api/v2/works/{id}/sections", headers=who).json()
    assert page["total"] == len(page["sections"]) == _work(api, id, who)["sections"]
    return [x["number"] for x in page["sections"]]


def _due(api, id):
    """Of this book, what the worker would be given, in order."""
    with api.d.store.reading() as s:
        return [s.works.section(c.section_id).number for c in s.queue.lease_candidates(Pool.TRANSLATE, 50) if c.work_id == id]


def test_it_is_gone_for_one_person_and_can_be_put_back(world, book):  # noqa: F811
    gone = _ids(world, book, 2, 4)
    out = _change(world, book, remove=gone)
    assert [x["number"] for x in out["removed"]] == [2, 4] and out["suggested"] == []
    assert _numbers(world, book) == [1, 3, 5, 6] and _numbers(world, book, PORT) == [1, 2, 3, 4, 5, 6]
    shelf = world.get("/api/v2/library", headers=ALAN).json()[0]
    assert (shelf["sections"], shelf["last_number"]) == (4, 6)           # the others keep their numbers
    place = lambda n, who: world.get(f"/api/v2/works/{book}/place?number={n}", headers=who).json()["offset"]
    assert (place(5, ALAN), place(5, PORT)) == (2, 4)
    one = world.get(f"/api/v2/sections/{gone[0]}", headers=ALAN).json()
    assert one["removed"] and not world.get(f"/api/v2/sections/{gone[0]}", headers=PORT).json()["removed"]
    assert _change(world, book, keep=gone[:1])["removed"][0]["number"] == 4
    assert _numbers(world, book) == [1, 2, 3, 5, 6]


def test_more_chapters_from_the_site_do_not_bring_it_back(world, book):  # noqa: F811
    _change(world, book, remove=_ids(world, book, 6))
    world.post(f"/api/novels/{book}/add-chapters", json={"max_chapters": 2}, headers=ALAN)
    _drain(world)
    assert _numbers(world, book) == [1, 2, 3, 4, 5, 7, 8]


def test_it_is_not_made_unless_somebody_else_wants_it(world, book):  # noqa: F811
    queue = lambda: world.get("/api/v2/queue", headers=ALAN).json()[-1]
    assert _due(world, book) == [1, 2, 3, 4, 5, 6] and queue()["to_do"] == 6
    gone = _ids(world, book, 1, 2)
    _change(world, book, remove=gone)
    assert _due(world, book) == [3, 4, 5, 6] and (queue()["to_do"], queue()["sections"]) == (4, 4)
    assert _jobs(world, book, Stage.TRANSLATE) == [1, 2, 3, 4, 5, 6]     # the jobs wait, so nothing has to be queued again
    world.put(f"/api/v2/library/{book}", headers=PORT)
    assert _due(world, book) == [1, 2, 3, 4, 5, 6] and queue()["to_do"] == 6
    _change(world, book, who=PORT, remove=gone[:1])
    assert _due(world, book) == [2, 3, 4, 5, 6]
    world.delete(f"/api/v2/library/{book}", headers=PORT)
    assert _due(world, book) == [3, 4, 5, 6]
    _change(world, book, keep=gone)
    assert _due(world, book) == [1, 2, 3, 4, 5, 6]


def test_the_rest_of_an_uploaded_book_does_not_wait_for_a_removed_first_chapter(world, book):  # noqa: F811
    with world.d.store.session() as s:
        s.con.execute("UPDATE works SET kind = 'upload_epub' WHERE id = ?", (book,))
    assert _due(world, book) == [1]
    _change(world, book, remove=_ids(world, book, 1))
    assert _due(world, book) == [2, 3, 4, 5, 6]


def test_skipped_ones_can_be_removed_too(world):  # noqa: F811
    id = _add(world, 41)
    _drain(world)
    _change(world, id, remove=_ids(world, id, 3, 42))
    assert _work(world, id)["skipped"]["count"] == 39 and _work(world, id, PORT)["skipped"]["count"] == 40
    hidden = world.get(f"/api/v2/works/{id}/sections?skipped=false", headers=ALAN).json()
    assert hidden["total"] == 2 == _work(world, id)["sections"] - 39
    assert world.post(f"/api/v2/works/{id}/skipped", json={}, headers=ALAN).json()["asked"] == 39
    assert 3 not in _jobs(world, id, Stage.ACQUIRE)
    assert _work(world, id)["status_counts"] == {"fetching": 39, "scraped": 2}


def test_likely_notes_are_suggested_until_somebody_decides(world, book):  # noqa: F811
    with world.d.store.session() as s:
        for number, title in enumerate(["第1章", "第2章", "请假一天", "第3章", "请假一天", "第4章"], 1):
            s.con.execute("UPDATE sections SET title = ? WHERE number = ?", (title, number))
    url = f"/api/v2/works/{book}/removed"
    ask = lambda who: [x["number"] for x in world.get(url, headers=who).json()["suggested"]]
    assert ask(ALAN) == [3, 5]
    first = world.get(url, headers=ALAN).json()["suggested"][0]
    assert (first["shown_number"], first["numbered"], first["title"]) == (2, False, "请假一天") and first["chars"] > 0
    out = _change(world, book, remove=_ids(world, book, 3), keep=_ids(world, book, 5))
    assert ([x["number"] for x in out["removed"]], out["suggested"]) == ([3], [])
    _change(world, book, keep=_ids(world, book, 3, who=PORT))
    assert ask(ALAN) == [] and ask(PORT) == [3, 5]


def test_what_is_refused(world, book):  # noqa: F811
    assert "isn’t in this book" in _change(world, book, remove=["nope"], code=400)["detail"]
    assert "every chapter" in _change(world, book, remove=_ids(world, book, *range(1, 7)), code=400)["detail"]
    assert _numbers(world, book) == [1, 2, 3, 4, 5, 6]                   # nothing of it was kept
    with world.d.store.session() as s:
        s.works.set_visibility(book, "private", world.d.now())
    assert world.get(f"/api/v2/works/{book}/removed", headers=PORT).status_code == 404
    _change(world, book, who=PORT, remove=[], code=404)


def test_deleting_the_book_takes_the_choices_along(world, book):  # noqa: F811
    _change(world, book, remove=_ids(world, book, 2))
    assert world.delete(f"/api/novels/{book}", headers=ALAN).status_code == 200
    with world.d.store.reading() as s:
        assert s.con.execute("SELECT COUNT(*) FROM section_choices").fetchone()[0] == 0
