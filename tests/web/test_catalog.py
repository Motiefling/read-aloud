"""The catalog and adding a book by its link."""

import re
from urllib.parse import parse_qs, urlparse

import pytest

sync_api = pytest.importorskip("playwright.sync_api")
expect = sync_api.expect


def _open(page, site):
    page.goto(f"{site}/#/catalog")
    expect(page.locator(".catalog li").first).to_be_visible()


def _add_sheet(page):
    page.get_by_role("button", name="Add a new book").click()
    return page.get_by_role("dialog", name="Add a book")


def test_the_catalog_agrees_with_the_api_and_search_is_the_servers(page, site):
    _open(page, site)
    works = page.request.get(f"{site}/api/v2/catalog").json()["works"]
    assert page.locator(".catalog h2").all_text_contents() == [w["title"] for w in works]
    assert page.locator(".catalog .mine").count() == sum(w["in_library"] for w in works)
    page.get_by_role("searchbox").fill(works[-1]["title"])
    expect(page.locator(".catalog li")).to_have_count(1)
    page.get_by_role("searchbox").fill("nothing like this")
    expect(page.get_by_role("status")).to_contain_text("No book in the catalog matches")


def test_tags_keep_or_hide_books_and_the_books_can_be_sorted(page, site):
    works = page.request.get(f"{site}/api/v2/catalog?sort=longest").json()["works"]
    for work, tags in ((works[0], ["chinese", "cultivation"]), (works[1], ["chinese"])):
        page.request.put(f"{site}/api/v2/library/{work['id']}")
        page.request.put(f"{site}/api/v2/library/{work['id']}/tags", data={"tags": tags})
    _open(page, site)
    tags, titles = page.get_by_role("group", name="Your tags"), page.locator(".catalog h2")
    expect(tags).to_be_visible()
    assert tags.bounding_box()["height"] >= 44      # a long list below must not squash it
    page.get_by_label("Sort").select_option("Longest first")
    expect(titles).to_have_text([w["title"] for w in works])
    tags.get_by_role("button", name="chinese").click()
    expect(titles).to_have_text([works[0]["title"], works[1]["title"]])
    expect(page.locator(".catalog .tags").first).to_have_text("chinese, cultivation")
    tags.get_by_role("button", name="cultivation").click()
    expect(titles).to_have_text([works[0]["title"]])
    tags.get_by_role("button", name="cultivation").click()
    expect(tags.get_by_role("button", name="Not cultivation")).to_be_focused()
    expect(titles).to_have_text([works[1]["title"]])
    page.get_by_role("link", name="Shelf", exact=True).click()
    page.get_by_role("link", name="Catalog", exact=True).click()
    expect(titles).to_have_text([works[1]["title"]])                   # still chosen
    tags.get_by_role("button", name="All").click()
    expect(titles).to_have_text([w["title"] for w in works])


def test_the_catalog_works_without_its_tags(page, site):
    page.route("**/api/v2/catalog/tags", lambda r: r.abort())
    _open(page, site)
    expect(page.get_by_role("group", name="Your tags")).to_be_hidden()


def test_add_to_shelf_changes_the_row_and_the_real_shelf(page, site):
    work = page.request.get(f"{site}/api/v2/catalog").json()["works"][0]
    page.request.delete(f"{site}/api/v2/library/{work['id']}")
    _open(page, site)
    row = page.locator(".catalog li").first
    row.get_by_role("button", name="Add").click()
    link = row.get_by_role("link", name=re.compile("on your shelf"))
    expect(link).to_be_focused()
    assert work["id"] in [e["work_id"] for e in page.request.get(f"{site}/api/v2/library").json()]
    link.click()
    expect(page.get_by_role("heading", name=work["title"])).to_be_visible()


def _made_up(page, total, slow=None):
    """`total` books, answered page by page. The answer to `slow` comes only when released."""
    held = []

    def answer(route):
        q = parse_qs(urlparse(route.request.url).query)
        words, offset, limit = q.get("q", [""])[0], int(q["offset"][0]), int(q["limit"][0])
        n = total if not words else 1
        works = [{"id": f"w{i}", "title": f"{words or 'Book'} {i}", "original_title": None, "source_lang": "en", "sections": i,
                  "acquire_state": "failed", "status_counts": {}, "in_library": False} for i in range(offset, min(n, offset + limit))]
        send = lambda: route.fulfill(json={"total": n, "offset": offset, "limit": limit, "works": works})  # noqa: E731
        held.append(send) if words and words == slow else send()

    page.route("**/api/v2/catalog?*", answer)
    return held


def test_long_catalogs_come_in_parts(page, site):
    _made_up(page, 130)
    _open(page, site)
    assert page.locator(".catalog li .muted").all_text_contents()[:3] == ["Couldn’t get the chapters", "1 chapter", "2 chapters"]
    page.get_by_role("button", name="Show more (70 left)").click()
    expect(page.get_by_role("link", name="Book 60")).to_be_focused()
    page.get_by_role("button", name="Show more (10 left)").click()
    expect(page.locator(".catalog li")).to_have_count(130)
    expect(page.get_by_role("button", name=re.compile("Show more"))).to_have_count(0)


def test_a_late_answer_to_an_older_search_is_dropped(page, site):
    held = _made_up(page, 5, slow="old")
    _open(page, site)
    page.get_by_role("searchbox").fill("old")
    page.wait_for_timeout(400)
    page.get_by_role("searchbox").fill("new")
    expect(page.locator(".catalog h2")).to_have_text(["new 0"])
    held[0]()
    page.wait_for_timeout(200)
    expect(page.locator(".catalog h2")).to_have_text(["new 0"])


def test_only_links_from_known_sites_can_be_added(page, site):
    _open(page, site)
    sheet = _add_sheet(page)
    expect(sheet).to_contain_text("Works with funs.me and dxmwx.org.")
    link, go = sheet.get_by_label("Link to the book"), sheet.get_by_role("button", name="Add to shelf")
    for text, fine in [("", False), ("not a link", False), ("https://example.com/book/1", False), ("javascript:alert(1)", False),
                       ("https://funs.me/book/1.html", True), ("www.fun8.us/book/1.html", True)]:
        link.fill(text)
        assert go.is_enabled() == fine, text
    link.fill("https://example.com/book/1")
    expect(sheet.get_by_role("alert")).to_have_text("Books can’t be added from example.com yet.")
    link.fill("https://funs.me/book/1.html")
    for many, fine in [("0", False), ("x", False), ("1.5", False), ("20", True)]:
        sheet.get_by_label("How many chapters").fill(many)
        assert go.is_enabled() == fine, many


def test_a_new_link_is_fetched_queued_and_put_on_the_shelf(page, site):
    _open(page, site)
    sheet = _add_sheet(page)
    sheet.get_by_label("Link to the book").fill("funs.me/book/987654.html")
    sheet.get_by_label("How many chapters").fill("20")
    with page.expect_request(lambda r: r.url.endswith("/api/novels") and r.method == "POST") as sent:
        page.keyboard.press("Enter")
    assert sent.value.post_data_json == {"url": "https://funs.me/book/987654.html", "max_chapters": 20}
    expect(page.locator(".toast")).to_contain_text("Added to your shelf and the queue")
    expect(sheet).to_have_count(0)
    new = next(e for e in page.request.get(f"{site}/api/v2/library").json() if e["title"] == "Untitled Novel")
    assert new["work_id"] in [q["work_id"] for q in page.request.get(f"{site}/api/v2/queue").json()]
    page.get_by_role("button", name="Open").click()
    expect(page).to_have_url(re.compile(new["work_id"]))


def test_a_link_the_catalog_has_only_goes_on_the_shelf(page, site):
    calls = []
    page.on("request", lambda r: calls.append(r.url) if r.method == "POST" else None)
    work = next(w for w in page.request.get(f"{site}/api/v2/works").json() if w["sections"])
    url = page.request.get(f"{site}/api/v2/works/{work['id']}").json()["sources"][0]["url"]
    page.route("**/api/v2/sources", lambda r: r.fulfill(json=[]))         # sites not known: any link may be tried
    _open(page, site)
    sheet = _add_sheet(page)
    sheet.get_by_label("Link to the book").fill(url)
    page.keyboard.press("Enter")
    expect(page.locator(".toast")).to_contain_text("Already in the catalog")
    assert [c for c in calls if c.endswith("/api/novels")] == []


def test_a_failed_add_says_so_in_the_sheet_and_keeps_the_link(page, site):
    page.route("**/api/v2/library", lambda r: r.abort() if r.request.method == "POST" else r.continue_())
    _open(page, site)
    sheet = _add_sheet(page)
    sheet.get_by_label("Link to the book").fill("https://funs.me/book/1.html")
    page.keyboard.press("Enter")
    expect(sheet.get_by_role("alert")).to_have_text("Can’t reach the server")
    expect(sheet.get_by_role("button", name="Add to shelf")).to_be_enabled()
    expect(sheet.get_by_label("Link to the book")).to_have_value("https://funs.me/book/1.html")


@pytest.mark.parametrize("state, asked_again", [("running", False), ("pending", False), ("failed", True)])
def test_a_book_still_being_fetched_is_not_started_over(page, site, state, asked_again):
    page.route("**/api/v2/library", lambda r: r.fulfill(json={"work_id": "w", "sections": 0}) if r.request.method == "POST" else r.fallback())
    page.route("**/api/v2/works/w", lambda r: r.fulfill(json={"id": "w", "sections": 0, "acquire_state": state}))
    calls = []
    page.route("**/api/novels", lambda r: (calls.append(r.request.method), r.fulfill(json={"novel_id": "w"})))
    _open(page, site)
    _add_sheet(page).get_by_label("Link to the book").fill("funs.me/book/1.html")
    page.keyboard.press("Enter")
    expect(page.locator(".toast")).to_contain_text("on your shelf now" if not asked_again else "and the queue")
    assert calls == (["POST"] if asked_again else [])


def test_the_add_button_stays_off_until_the_answer_is_there(page, site):
    held = []
    page.route("**/api/v2/library", lambda r: held.append(r) if r.request.method == "POST" else r.fallback())
    _open(page, site)
    sheet = _add_sheet(page)
    sheet.get_by_label("Link to the book").fill("funs.me/book/1.html")
    page.keyboard.press("Enter")
    expect(sheet.get_by_role("button", name="Adding")).to_be_disabled()
    sheet.get_by_label("How many chapters").fill("5")
    expect(sheet.get_by_role("button", name="Adding")).to_be_disabled()
    page.keyboard.press("Enter")
    page.wait_for_timeout(100)
    assert len(held) == 1
    held[0].abort()
    expect(sheet.get_by_role("button", name="Add to shelf")).to_be_enabled()
    expect(sheet.get_by_role("alert")).to_have_text("Can’t reach the server")


def test_two_quick_taps_on_show_more_add_the_books_once(page, site):
    _made_up(page, 130)
    _open(page, site)
    page.get_by_role("button", name="Show more (70 left)").evaluate("(b) => { b.click(); b.click(); }")
    expect(page.locator(".catalog li")).to_have_count(120)
    page.wait_for_timeout(200)
    titles = page.locator(".catalog h2").all_text_contents()
    assert len(titles) == len(set(titles)) == 120
