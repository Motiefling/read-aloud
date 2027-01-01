"""The chapter numbers people see (D54), from books added in each of the ways there are."""

from .test_acquire_pool import ALAN, chapter_url
from .test_skipped import _add, _drain, world  # noqa: F401


def _listen(api, work, number):
    found = api.get(f"/api/v2/works/{work}/sections", headers=ALAN).json()["sections"]
    section = next(x for x in found if x["shown_number"] == number)
    saved = api.put(f"/api/v2/library/{work}/progress", json={"section_id": section["id"], "position_s": 5}, headers=ALAN).json()
    entry = next(e for e in api.get("/api/v2/library", headers=ALAN).json() if e["work_id"] == work)
    assert saved == entry["progress"] == api.get(f"/api/v2/library/{work}/progress", headers=ALAN).json()
    one = api.get(f"/api/v2/works/{work}", headers=ALAN).json()
    assert (one["last_number"], one["number_offset"]) == (entry["last_number"], entry["number_offset"])
    assert api.get(f"/api/v2/sections/{section['id']}", headers=ALAN).json()["shown_number"] == number
    return section["number"], entry["progress"]["shown_number"], entry["last_number"], entry["sections"]


def test_added_by_the_link_of_a_later_chapter(world):
    r = world.post("/api/novels", json={"url": chapter_url(40), "title": "Fake", "max_chapters": 11}, headers=ALAN)
    _drain(world)
    assert _listen(world, r.json()["novel_id"], 43) == (4, 43, 50, 11)


def test_started_at_a_chapter_number(world):
    work = _add(world, 40, 11)
    _drain(world)
    assert _listen(world, work, 43) == (43, 43, 50, 50)


def test_skipped_chapters_are_asked_for_by_the_number_shown(world):
    """A book whose list begins with chapter 11."""
    work = _add(world, 40, 2)
    _drain(world)
    with world.d.store.session() as s:
        s.works.con.execute("UPDATE sections SET title = '第' || (number + 10) || '章' WHERE work_id = ?", (work,))
    asked = world.post(f"/api/v2/works/{work}/skipped", json={"chapters": "11-12"}, headers=ALAN).json()["asked"]
    found = world.get(f"/api/v2/works/{work}/sections", headers=ALAN).json()["sections"]
    assert asked == 2 and [x["number"] for x in found if not x["skipped"]][:2] == [1, 2]


def test_a_book_without_chapters_has_no_last_number(world):
    work = _add(world, 40)
    assert world.get(f"/api/v2/works/{work}", headers=ALAN).json()["last_number"] is None
