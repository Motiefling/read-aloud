"""The shelf: what it shows for the real API, for a made-up shelf, and when something is wrong."""

import json
import re

import pytest

sync_api = pytest.importorskip("playwright.sync_api")
expect = sync_api.expect


def _work(id, title, original, sections, ready, lang="zh"):
    return {"id": id, "title": title, "original_title": original, "source_lang": lang, "target_lang": "en",
            "kind": "web_serial", "author": None, "acquire_state": "done", "sections": sections,
            "status_counts": {"audio_ready": ready, "pending": sections - ready}, "in_queue": False,
            "visibility": "catalog", "added_by_me": True, "in_library": True}


def _entry(work, tags=(), number=None, at="2026-12-01", position=0, added="2026-11-01"):
    progress = number and {"section_id": f"{work['id']}-{number}", "number": number, "position_s": position,
                           "speed": 2.0, "block_id": None, "updated_at": at}
    return {"work_id": work["id"], "title": work["title"], "added_at": added, "tags": list(tags), "preset_hash": None,
            "progress": progress, "sections": work["sections"], "status_counts": work["status_counts"]}


SAY = _work("say", "Strongest Abandoned Young Master", "最強棄少", 2384, 1310)
WEST = _work("west", "Journey to the West", "西遊記", 100, 100)
GODS = _work("gods", "Investiture of the Gods", "封神演義", 100, 38)
LIBERTY = _work("lib", "On Liberty", None, 5, 5, lang="en")
BOOKS = [(WEST, _entry(WEST, ["classic"], 40)),
         (SAY, _entry(SAY, ["cultivation", "urban"], 1126, at="2026-12-30", position=848)),
         (GODS, _entry(GODS, ["classic", "cultivation"])),
         (LIBERTY, _entry(LIBERTY, ["<b>odd</b>"], added="2026-10-01"))]


def _answer(page, path, body, status=200):
    page.route(re.compile(re.escape("/api/v2" + path) + r"(\?|$)"),
               lambda r: r.fulfill(status=status, content_type="application/json", body=json.dumps(body)))


def _shelf(page, site, books=BOOKS):
    works = [w for w, _ in books]
    _answer(page, "/catalog", {"total": len(works), "offset": 0, "limit": 1000, "works": works})
    _answer(page, "/library", [e for _, e in books])
    _answer(page, "/sections/say-1126", {"id": "say-1126", "render": {"duration_s": 1696}})
    page.goto(site)
    return page


def _titles(page):
    return page.locator(".books h3").all_text_contents()


def test_the_fixture_shelf_agrees_with_the_api(page, site):
    page.goto(site)
    expect(page.get_by_role("heading", name="Your shelf")).to_be_visible()
    expect(page.locator(".books")).to_be_visible()
    entries = page.request.get(f"{site}/api/v2/library").json()
    hero = page.locator(".current h2").all_text_contents()
    assert entries and sorted(hero + _titles(page)) == sorted(e["title"] for e in entries)
    assert len(hero) == any(e["progress"] for e in entries)


def test_resume_is_for_the_last_book_played(page, site):
    _shelf(page, site)
    now = page.locator(".current")
    expect(now).to_contain_text("Strongest Abandoned Young Master")
    expect(now).to_contain_text("Chapter 1,126 of 2,384")
    expect(now).to_contain_text("7 min left at 2x")
    expect(now.get_by_role("link", name="Resume")).to_have_attribute("href", "#/player/say")
    assert _titles(page) == ["Journey to the West", "Investiture of the Gods", "On Liberty"]
    assert page.locator(".books .muted").all_text_contents() == ["40 of 100", "38 of 100 ready", "5, not started"]


def test_resume_still_works_without_the_time_left(page, site):
    page.route("**/api/v2/sections/**", lambda r: r.abort())
    works = [SAY]
    _answer(page, "/catalog", {"total": 1, "offset": 0, "limit": 1000, "works": works})
    _answer(page, "/library", [BOOKS[1][1]])
    page.goto(site)
    expect(page.locator(".current")).to_contain_text("Chapter 1,126 of 2,384")
    expect(page.get_by_role("link", name="Resume")).to_be_visible()


def test_search_and_filters(page, site):
    _shelf(page, site)
    page.get_by_role("button", name="Search and filter").click()
    box = page.get_by_role("searchbox", name="Search your shelf")
    expect(box).to_be_focused()
    box.fill("journey")
    assert _titles(page) == ["Journey to the West"]
    box.fill("棄少")
    assert _titles(page) == ["Strongest Abandoned Young Master"]
    box.fill("")
    page.get_by_role("button", name="classic").click()
    assert _titles(page) == ["Journey to the West", "Investiture of the Gods"]
    page.get_by_role("button", name="Ready").click()
    assert _titles(page) == ["Journey to the West", "On Liberty"]
    box.fill("nothing like this")
    page.get_by_role("button", name="Clear the search").click()
    expect(page.locator(".current")).to_be_visible()


def test_tags_are_shown_as_text_never_as_markup(page, site):
    _shelf(page, site)
    page.get_by_role("button", name="Search and filter").click()
    expect(page.get_by_role("button", name="<b>odd</b>")).to_be_visible()


def test_an_empty_shelf_says_what_to_do(page, site):
    _shelf(page, site, books=[])
    expect(page.get_by_role("heading", name="Nothing here yet")).to_be_visible()
    expect(page.get_by_role("link", name="Browse the catalog")).to_be_visible()


@pytest.mark.parametrize("status, title", [
    (None, "Can’t reach the server"), (502, "Can’t reach the server"),
    (401, "The server doesn’t know who you are"), (500, "The server ran into a problem")])
def test_problems_are_named_and_can_be_retried(page, site, status, title):
    page.route("**/api/v2/**", lambda r: r.abort() if status is None else r.fulfill(
        status=status, content_type="application/json", body='{"detail": "test"}'))
    page.goto(site)
    expect(page.get_by_role("alert")).to_contain_text(title)
    page.unroute("**/api/v2/**")
    page.get_by_role("button", name="Try again").click()
    expect(page.locator(".books")).to_be_visible()


def test_every_shared_part_loads_and_menus_close_on_escape(page, site):
    page.goto(f"{site}/parts.html")
    page.get_by_role("button", name="Open a menu").click()
    sheet = page.get_by_role("dialog", name="Chapter 12")
    expect(sheet).to_be_visible()
    page.keyboard.press("Escape")
    expect(sheet).to_have_count(0)
    page.get_by_role("button", name="Show a message").click()
    page.get_by_role("button", name="Undo").click()
    expect(page.locator(".toast")).to_have_count(0)
    page.get_by_role("button", name="Dark").click()
    assert page.evaluate("document.documentElement.dataset.theme") == "dark"
