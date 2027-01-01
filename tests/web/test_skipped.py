"""Starting a novel at a chapter number: the sheet that adds it, and the skipped chapters on its page (D49), against the
real API with a made-up site."""

import asyncio
from concurrent.futures import ThreadPoolExecutor

import pytest

from readaloud.apps.server.acquire_pool import AcquirePool
from tests.compat.test_skipped import ListedSite

sync_api = pytest.importorskip("playwright.sync_api")
expect = sync_api.expect


@pytest.fixture
def book(page, site):
    """Started at chapter 41, with 12 chapters from there."""
    url = f"https://fake.example/book/{id(page)}.html"
    work = page.request.post(f"{site}/api/novels", data={"url": url, "title": "The Lamp", "max_chapters": 12, "start_number": 41}).json()["novel_id"]
    source, d = ListedSite(n_chapters=60), site.deps

    def fetch():
        pool = AcquirePool(d, lambda url: source, sleep=lambda s: asyncio.sleep(0))

        async def go():
            while await pool.run_once() or await pool.fill_one():
                pass
        with ThreadPoolExecutor() as other:                        # Playwright has a loop running in this one
            other.submit(asyncio.run, go()).result()
    fetch()
    page.goto(f"{site}/#/book/{work}")
    expect(_row(page, 41)).to_be_in_viewport()
    return work, fetch


def _row(page, n):
    return page.locator(".chapter", has=page.locator(".number", has_text=f"{n}")).filter(has_text=f"第{n}章")


def test_the_page_opens_at_the_chapter_it_was_started_at(page, site, book):
    expect(_row(page, 41)).to_be_in_viewport()
    expect(_row(page, 41)).to_contain_text("Not ready")
    expect(_row(page, 1)).to_have_count(0)                       # far above: not drawn
    expect(page.locator(".skipped")).to_contain_text("40 chapters skipped")
    page.get_by_role("textbox", name="Jump to chapter number").fill("7")
    expect(_row(page, 7)).to_contain_text("Skipped")


def test_hiding_and_showing_them(page, site, book):
    page.get_by_role("button", name="Hide skipped chapters").click()
    expect(page.locator(".skipped")).to_contain_text("40 chapters skipped, hidden")
    expect(page.locator(".chapter").first).to_contain_text("41")
    expect(page.locator(".chapter")).to_have_count(12)
    page.reload()
    expect(page.locator(".chapter")).to_have_count(12)           # remembered
    page.get_by_role("button", name="Show skipped chapters").click()
    expect(page.get_by_role("button", name="Hide skipped chapters")).to_be_visible()
    expect(_row(page, 41)).to_be_in_viewport()
    page.get_by_role("textbox", name="Jump to chapter number").fill("7")
    expect(_row(page, 7)).to_contain_text("Skipped")


def test_getting_one_and_then_a_range(page, site, book):
    work, fetch = book
    page.get_by_role("textbox", name="Jump to chapter number").fill("7")
    _row(page, 7).get_by_role("button", name="第7章").click()
    page.get_by_role("button", name="Get this chapter").click()
    expect(page.locator(".toast")).to_contain_text("Getting 1 chapter.")
    expect(_row(page, 7)).to_contain_text("Not ready")           # and the list stayed where it was
    expect(page.locator(".skipped")).to_contain_text("39 chapters skipped")
    page.get_by_role("button", name="Get skipped chapters").click()
    page.get_by_role("textbox", name="Which ones").fill("1-5")
    page.get_by_role("button", name="Get chapters").click()
    expect(page.locator(".skipped")).to_contain_text("34 chapters skipped")
    fetch()
    found = page.request.get(f"{site}/api/v2/works/{work}/sections").json()["sections"]
    assert [x["number"] for x in found if x["status"] == "scraped"] == [1, 2, 3, 4, 5, 7, *range(41, 53)]


def test_a_range_nobody_understands_is_explained(page, site, book):
    page.get_by_role("button", name="Get skipped chapters").click()
    page.get_by_role("textbox", name="Which ones").fill("five")
    page.get_by_role("button", name="Get chapters").click()
    expect(page.locator(".toast")).to_contain_text("isn’t clear")


def test_the_sheet_sends_the_chapter_number(page, site):
    page.goto(f"{site}/#/shelf")
    page.get_by_role("button", name="Add a book").click()
    sheet = page.get_by_role("dialog", name="Add a book")
    sheet.get_by_label("Link to the book").fill("funs.me/book/4242.html")
    start, go, hint = sheet.get_by_label("Start from chapter"), sheet.get_by_role("button", name="Add to shelf"), sheet.get_by_text("listed as skipped")
    for text, fine, said in [("0", False, False), ("x", False, False), ("1", True, False), ("500", True, True)]:
        start.fill(text)
        assert (go.is_enabled(), hint.is_visible()) == (fine, said), text
    with page.expect_request(lambda r: r.url.endswith("/api/novels") and r.method == "POST") as sent:
        go.click()
    assert sent.value.post_data_json == {"url": "https://funs.me/book/4242.html", "max_chapters": None, "start_number": 500}
