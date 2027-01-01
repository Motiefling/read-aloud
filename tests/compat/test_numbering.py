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
    assert one["last_number"] == entry["last_number"]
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


def _titled(api, *titles):
    """A book with these chapter titles."""
    work = api.post("/api/novels", json={"url": chapter_url(1), "title": "Fake", "max_chapters": len(titles)}, headers=ALAN).json()["novel_id"]
    _drain(api)
    _retitle(api, work, *titles)
    return work


def _retitle(api, work, *titles):
    with api.d.store.session() as s:
        for n, title in enumerate(titles, 1):
            s.works.con.execute("UPDATE sections SET title = ? WHERE work_id = ? AND number = ?", (title, work, n))


def _sections(api, work):
    return api.get(f"/api/v2/works/{work}/sections", headers=ALAN).json()["sections"]


def test_notices_and_double_chapters_dont_push_the_numbers(world):
    work = _titled(world, "第1章", "通知", "第2章（上）", "第2章（下）", "第3章", "第4章")
    assert [(x["number"], x["shown_number"], x["numbered"]) for x in _sections(world, work)] == [
        (1, 1, True), (2, 1, False), (3, 2, True), (4, 2, True), (5, 3, True), (6, 4, True)]
    place = lambda n: world.get(f"/api/v2/works/{work}/place?number={n}", headers=ALAN).json()["offset"]
    assert [place(n) for n in (1, 2, 3, 4, 99)] == [0, 2, 4, 5, 5]
    names = world.get(f"/api/v2/works/{work}/names?number=5&number=2&number=77", headers=ALAN).json()
    assert [(x["number"], x["shown_number"], x["title"]) for x in names] == [(5, 3, "第3章"), (2, 1, "通知")]


def test_any_corrected_title_is_seen_at_once(world):
    work = _titled(world, "第121章", "第122章", "第123章")
    assert _sections(world, work)[2]["shown_number"] == 123
    _retitle(world, work, "第121章", "第122章", "第124章")
    assert _sections(world, work)[2]["shown_number"] == 124


def test_read_marks_and_notes_stay_on_their_chapters(world):
    work = _titled(world, *[f"第{n}章" for n in range(1, 7)])
    world.put(f"/api/me/listened/{work}/5", headers=ALAN)
    world.post(f"/api/novels/{work}/notes", json={"chapter_number": 5, "title": "", "body": "Who?", "shared": False}, headers=ALAN)
    fifth = _sections(world, work)[4]["id"]
    _retitle(world, work, "第1章", "通知", "第2章", "第3章", "第4章", "第5章")
    shown = next(x for x in _sections(world, work) if x["number"] == 5)
    assert (shown["id"], shown["shown_number"]) == (fifth, 4), "a new title is seen at once"
    assert world.get("/api/me", headers=ALAN).json()["listened"][work] == [5]
    assert world.get(f"/api/novels/{work}/notes", headers=ALAN).json()[0]["chapter_number"] == 5


def test_a_place_in_a_list_without_the_skipped_ones(world):
    work = _add(world, 40, 5)
    _drain(world)
    place = lambda n, skipped: world.get(f"/api/v2/works/{work}/place?number={n}&skipped={skipped}", headers=ALAN).json()["offset"]
    assert [place(42, "true"), place(42, "false"), place(7, "true"), place(7, "false")] == [41, 2, 6, 0]
    one = _sections(world, work)[6]
    assert world.post(f"/api/v2/works/{work}/skipped", json={"section_id": one["id"]}, headers=ALAN).json()["asked"] == 1
    assert [x["number"] for x in _sections(world, work) if not x["skipped"]][0] == 7
