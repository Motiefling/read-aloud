"""The shelf: what it shows for the real API, for a made-up shelf, and when something is wrong."""

import json
import re
from dataclasses import replace

import pytest

from readaloud.base.vocab import AcquireState, WorkKind
from readaloud.core.ports.source import BookLink

sync_api = pytest.importorskip("playwright.sync_api")
expect = sync_api.expect


def _work(id, title, original, sections, ready, lang="zh"):
    return {"id": id, "title": title, "original_title": original, "source_lang": lang, "target_lang": "en",
            "kind": "web_serial", "author": None, "acquire_state": "done", "sections": sections,
            "status_counts": {"audio_ready": ready, "scraped": sections - ready}, "in_queue": False,
            "visibility": "catalog", "added_by_me": True, "in_library": True}


def _entry(work, tags=(), number=None, at="2026-12-01", position=0, added="2026-11-01"):
    progress = number and {"section_id": f"{work['id']}-{number}", "number": number, "position_s": position,
                           "speed": 2.0, "block_id": None, "updated_at": at}
    shown = {k: work[k] for k in ("title", "original_title", "source_lang", "acquire_state", "visibility")}
    return {"work_id": work["id"], **shown, "added_at": added, "tags": list(tags), "preset_hash": None,
            "cover_url": work.get("cover_url"), "progress": progress, "sections": work["sections"],
            "number_offset": 0, "last_number": work["sections"], "status_counts": work["status_counts"]}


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


def test_it_keeps_itself_up_to_date_until_everything_is_done(page, site):
    page.clock.install()
    scan = {**_work("scan", "A Scanned Paper", None, 0, 0, lang="en"), "acquire_state": "pending"}
    _shelf(page, site, [(scan, {**_entry(scan), "kind": "upload_pdf"})])
    line = page.locator(".books .muted")
    expect(line).to_have_text("Reading the scan")
    page.locator(".books a.book").focus()
    asked = []
    page.on("request", lambda r: asked.append(r.url) if r.url.endswith("/library") else None)

    def then(ready):
        done = _work("scan", "A Scanned Paper", None, 1, ready, lang="en")
        _answer(page, "/library", [{**_entry(done), "kind": "upload_pdf"}])
    then(0)
    page.clock.run_for(5_000)
    expect(line).to_have_text("0 of 1 ready")
    then(1)
    page.clock.run_for(15_000)
    expect(line).to_have_text("Not started")
    expect(page.locator(".books a.book")).to_be_focused()
    page.clock.run_for(60_000)
    assert len(asked) == 2, "nothing is left to wait for"


def test_resume_is_for_the_last_book_played(page, site):
    _shelf(page, site)
    now = page.locator(".current")
    expect(now).to_contain_text("Strongest Abandoned Young Master")
    expect(now).to_contain_text("Chapter 1,126 of 2,384")
    expect(now).to_contain_text("7 min left at 2x")
    expect(now.get_by_role("button", name="Resume")).to_be_visible()
    assert _titles(page) == ["Journey to the West", "Investiture of the Gods", "On Liberty"]
    assert page.locator(".books .muted").all_text_contents() == ["Chapter 40 of 100", "38 of 100 ready", "5, not started"]


def test_the_count_is_the_chapter_somebody_is_on(page, site):
    """By the book's own numbers, never how many were heard or are ready."""
    def one(id, sections, number, offset=0, last=None):
        work = _work(id, id, None, sections, 35)
        entry = _entry(work, number=number)
        entry["progress"]["shown_number"] = number and number + offset
        return work, entry | {"number_offset": offset, "last_number": last or sections + offset}
    unnumbered = one("unnumbered", 8, 3)
    unnumbered[1]["progress"] |= {"number": None, "shown_number": None}
    _shelf(page, site, [(SAY, _entry(SAY, number=1126, at="2026-12-30")), one("later", 101, 31, offset=399),
                        one("skipped", 500, 430), one("gaps", 90, 95, last=97), one("file", 1, 1), unnumbered])
    notes = dict(zip(_titles(page), page.locator(".books .muted").all_text_contents()))
    assert notes == {"later": "Chapter 430 of 500", "skipped": "Chapter 430 of 500", "gaps": "Chapter 95 of 97",
                     "file": "Started", "unnumbered": "Started"}


def test_resume_still_works_without_the_time_left(page, site):
    page.route("**/api/v2/sections/**", lambda r: r.abort())
    _answer(page, "/library", [BOOKS[1][1]])
    page.goto(site)
    expect(page.locator(".current")).to_contain_text("Chapter 1,126 of 2,384")
    expect(page.get_by_role("button", name="Resume")).to_be_visible()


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


def test_the_real_cover_shows_and_a_broken_one_leaves_the_stitched_book(page, site):
    dot = ('<svg xmlns="http://www.w3.org/2000/svg" width="300" height="400"><rect width="300" height="400" fill="teal"/></svg>')
    page.route("**/api/v2/works/west/cover", lambda r: r.fulfill(content_type="image/svg+xml", body=dot))
    page.route("**/api/v2/works/gods/cover", lambda r: r.fulfill(status=404, body=""))
    west, gods = WEST | {"cover_url": "/api/v2/works/west/cover"}, GODS | {"cover_url": "/api/v2/works/gods/cover"}
    _shelf(page, site, [(west, _entry(west)), (gods, _entry(gods)), (LIBERTY, _entry(LIBERTY))])
    book = lambda title: page.locator(".books li", has_text=title).locator(".cover")
    expect(book("Journey to the West").locator("img")).to_be_visible()
    page.wait_for_function("document.querySelector('.cover img')?.naturalWidth === 300")
    outer, inner = book("Journey to the West").bounding_box(), book("Journey to the West").locator("img").bounding_box()
    assert abs(outer["width"] - inner["width"]) < 3 and abs(outer["height"] - inner["height"]) < 3
    for title in ("Investiture of the Gods", "On Liberty"):
        expect(book(title).locator("img")).to_have_count(0)
        expect(book(title).locator(".slip")).to_be_visible()


def test_a_book_its_site_wont_give_says_why(page, site):
    url, why = "https://funs.me/book/987.html", "Only people signed in there can read this."
    work_id = page.request.post(f"{site}/api/novels", data={"url": url}).json()["novel_id"]
    page.goto(f"{site}/#/book/{work_id}")
    page.get_by_text("Getting chapters").wait_for()
    with site.deps.store.session() as s:
        s.acquire.finish(work_id, "failed", "2026-01-02 00:00:00", why)
        s.works.save_work(replace(s.works.get_work(work_id), acquire_state=AcquireState.FAILED))
    page.reload()
    page.get_by_text(why).wait_for()


def test_a_book_with_some_chapters_says_why_there_are_no_more(page, site):
    with site.deps.store.session() as s:
        work = next(w for w in s.works.list_works() if s.works.last_section(w.id))
        s.acquire.request(work.id, remaining=None, start_url=None, requested_by=None, now="2026-01-02 00:00:00")
        s.acquire.waits(work.id, "The site is busy. This goes on by itself.")
    page.goto(f"{site}/#/book/{work.id}")
    page.get_by_text(re.compile(r"(chapter .* of |\d chapters?\.|Started).*The site is busy\. This goes on by itself\.")).wait_for()
    with site.deps.store.session() as s:
        s.acquire.finish(work.id, "done", "2026-01-02 00:00:00")


def test_a_story_from_ao3_is_private_unless_the_box_is_ticked(page, site):
    d, ao3 = site.deps, "archiveofourown.org"
    before = d.sites, d.site_kinds, d.read_link
    d.sites, d.site_kinds = [*d.sites, ao3], {ao3: WorkKind.AO3}
    d.read_link = lambda url: BookLink(url, WorkKind.AO3, "en") if ao3 in url else BookLink(url)
    try:
        for number, tick in ((21, False), (22, True)):
            page.goto(f"{site}/#/shelf")
            page.reload()
            page.get_by_role("button", name="Add a book").click()
            sheet = page.get_by_role("dialog")
            box, link = sheet.get_by_label(re.compile("Share to the catalog")), sheet.get_by_label("Link to the book")
            expect(sheet.get_by_role("status")).to_contain_text(ao3)
            link.fill("https://funs.me/book/1.html")
            expect(box).to_be_hidden()                       # web novels are everybody's
            link.fill(f"https://{ao3}/works/{number}")
            expect(box).not_to_be_checked()
            box.set_checked(tick)
            sheet.get_by_role("button", name="Add to shelf").click()
            page.locator(".toast").get_by_role("button", name="Open").click()
            expect(page).to_have_url(re.compile("#/book/"))
            work = page.url.split("/")[-1]
            assert page.request.get(f"{site}/api/v2/works/{work}").json()["visibility"] == ("catalog" if tick else "private")
            page.get_by_role("button", name="More for this book").click()
            expect(page.get_by_role("button", name="Make it private" if tick else "Share to the catalog")).to_be_visible()
    finally:
        d.sites, d.site_kinds, d.read_link = before


def test_a_busy_site_shows_on_the_shelf_and_in_the_queue_until_the_title_comes(page, site):
    page.clock.install()
    work_id = page.request.post(f"{site}/api/novels", data={"url": "https://funs.me/book/988.html"}).json()["novel_id"]
    page.goto(f"{site}/#/shelf")
    line = page.locator(f'[data-note="{work_id}"]')
    expect(line).to_have_text("Getting chapters")
    with site.deps.store.session() as s:
        s.acquire.waits(work_id, "The site is busy. This goes on by itself.")
    page.clock.run_for(6000)
    expect(line).to_have_text("Waiting, the site is busy")
    with site.deps.store.session() as s:
        s.works.save_work(replace(s.works.get_work(work_id), title="A Night on the Lake"))
    page.clock.run_for(6000)
    expect(page.locator(".books li", has_text="A Night on the Lake")).to_contain_text("Waiting, the site is busy")
    page.goto(f"{site}/#/queue")
    expect(page.locator("li", has_text="A Night on the Lake")).to_contain_text("Waiting, the site is busy")
    with site.deps.store.session() as s:
        s.acquire.finish(work_id, "done", "2026-01-02 00:00:00")
