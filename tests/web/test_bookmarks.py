"""Bookmarks: adding a link to a site that can't be read, and the fold at the bottom of the shelf."""

import pytest

sync_api = pytest.importorskip("playwright.sync_api")
expect = sync_api.expect


@pytest.fixture(autouse=True)
def sites(site):
    before = list(site.deps.sites)
    yield
    site.deps.sites = before


def _keep(page, site, address, title=""):
    page.goto(f"{site}/#/shelf")
    page.get_by_role("button", name="Add a book").click()
    sheet = page.get_by_role("dialog")
    expect(sheet.get_by_role("status")).to_contain_text("Works with")
    sheet.get_by_label("Link to the book").fill(address)
    sheet.get_by_label("Title").fill(title)
    sheet.get_by_role("button", name="Add bookmark").click()
    expect(page.get_by_text("It’s with the bookmarks at the bottom of your shelf")).to_be_visible()


def _fold(page):
    fold = page.locator("details.bookmarks")
    fold.locator("summary").click()
    return fold


def test_a_link_to_an_unknown_site_becomes_a_bookmark(page, site):
    page.goto(f"{site}/#/shelf")
    page.get_by_role("button", name="Add a book").click()
    sheet = page.get_by_role("dialog")
    expect(sheet.get_by_role("status")).to_contain_text("Works with")
    expect(sheet.get_by_label("Title")).to_be_hidden()
    sheet.get_by_label("Link to the book").fill("www.one.example/book/1")
    expect(sheet.get_by_role("status")).to_have_text(
        "one.example isn’t supported yet, so this will be placed on your shelf as a bookmark and not queued.")
    expect(sheet.get_by_label("How many chapters")).to_be_hidden()
    sheet.get_by_role("button", name="Add bookmark").click()
    fold = page.locator("details.bookmarks")
    expect(fold.locator("ul")).to_be_hidden()                  # folded away
    _fold(page)
    link = fold.get_by_role("link", name="one.example/book/1")
    assert link.get_attribute("href") == "https://www.one.example/book/1" and link.get_attribute("target") == "_blank"
    expect(page.locator(".books h3", has_text="one.example")).to_have_count(0)


def test_nothing_is_queued_when_the_sites_did_not_load(page, site):
    page.route("**/api/v2/sources", lambda route: route.abort())
    page.goto(f"{site}/#/shelf")
    page.get_by_role("button", name="Add a book").click()
    sheet = page.get_by_role("dialog")
    sheet.get_by_label("Link to the book").fill("https://six.example/1")
    sheet.get_by_role("button", name="Add to shelf").click()
    expect(sheet.get_by_role("alert")).to_have_text("Can’t reach the server")
    page.unroute("**/api/v2/sources")
    sheet.get_by_role("button", name="Add to shelf").click()
    expect(page.get_by_text("It’s with the bookmarks at the bottom of your shelf")).to_be_visible()


def test_several_are_retried_at_once(page, site):
    _keep(page, site, "https://two.example/1", "Second Lantern")
    _keep(page, site, "https://three.example/1", "Third Lantern")
    fold = _fold(page)
    retry = fold.get_by_role("button", name="Retry")
    expect(retry).to_be_disabled()
    fold.get_by_label("Select Second Lantern").check()
    retry.click()
    expect(page.get_by_text("This site still isn’t supported")).to_be_visible()
    expect(fold).to_have_attribute("open", "")                 # it stays as it was
    site.deps.sites = [*site.deps.sites, "two.example"]
    page.reload()
    expect(fold.locator("summary")).to_contain_text("1 can be added now")
    _fold(page)
    fold.get_by_label("Select all").check()
    retry.click()
    expect(page.get_by_text("1 book is in the queue now.")).to_be_visible()
    expect(page.locator(".books h3", has_text="Second Lantern")).to_be_visible()
    expect(fold.get_by_role("link", name="Third Lantern")).to_be_visible()


def test_removing_can_be_undone_and_searching_opens_the_fold(page, site):
    _keep(page, site, "https://four.example/1", "Fourth Lantern")
    fold = _fold(page)
    fold.get_by_label("Select Fourth Lantern").check()
    fold.get_by_role("button", name="Remove").click()
    expect(page.get_by_text("Bookmark removed")).to_be_visible()
    expect(page.get_by_role("link", name="Fourth Lantern")).to_have_count(0)
    page.get_by_role("button", name="Undo").click()
    expect(page.get_by_text("Back on your shelf")).to_be_visible()
    page.reload()
    page.get_by_role("button", name="Search and filter").click()
    page.get_by_role("searchbox").fill("fourth")
    expect(page.get_by_role("link", name="Fourth Lantern")).to_be_visible()


def test_a_bookmarks_page_offers_its_site_and_a_retry(page, site):
    _keep(page, site, "https://five.example/1", "Fifth Lantern")
    _fold(page).get_by_role("button", name="More for Fifth Lantern").click()
    expect(page.get_by_role("link", name="Open original site")).to_be_visible()
    expect(page.get_by_text("Bookmark. five.example isn’t supported yet")).to_be_visible()
    expect(page.get_by_role("button", name="Get more chapters")).to_have_count(0)
    page.get_by_role("button", name="Retry").click()
    expect(page.get_by_text("This site still isn’t supported")).to_be_visible()


@pytest.mark.parametrize("width", [320, 390, 1440])
def test_the_bookmarks_fit(page, site, width):
    _keep(page, site, "https://a-site-with-a-rather-long-name.example/a/very/long/address/without/any/title/1234567890123456789")
    page.set_viewport_size({"width": width, "height": 800})
    _fold(page)
    assert page.locator(".screen").first.evaluate("(el) => el.scrollWidth - el.clientWidth") <= 0
    for box in page.locator(".bookmarks button, .bookmarks .tick").all():
        assert box.bounding_box()["height"] >= 44
