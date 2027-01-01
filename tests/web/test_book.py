"""The book page: the long chapter list (requirements: one continuous scroll, Jump to, number box),
its menus, and the same page against the real API."""

import re

import pytest

from .made_up import TOTAL, Server, number

sync_api = pytest.importorskip("playwright.sync_api")
expect = sync_api.expect

ON_SCREEN = """() => { const box = document.querySelector('.chapters').getBoundingClientRect();
  return [...document.querySelectorAll('.chapter')].filter((r) => { const b = r.getBoundingClientRect();
    return b.bottom > box.top + 1 && b.top < box.bottom - 1; })
    .sort((a, b) => a.offsetTop - b.offsetTop).map((r) => ({ at: +r.getAttribute('aria-posinset'), number: r.querySelector('.number')?.textContent.replace(',', '') })); }"""


def _open(page, site, **kw):
    server = Server(page, **kw)
    page.goto(f"{site}/#/book/say")
    page.wait_for_function("document.querySelectorAll('.chapter .number').length > 5")
    return server


def _top(page):
    page.wait_for_function(f"({ON_SCREEN})().every((r) => r.number)")
    return page.evaluate(ON_SCREEN)[0]["at"]


def test_opens_at_the_current_chapter_with_the_one_before_above_it(page, site):
    _open(page, site)
    assert _top(page) == 1125
    now = page.locator(".chapter.now")
    expect(now).to_contain_text("1,127")            # its number: the site skipped one before it
    expect(now).to_contain_text("Lantern 1126")
    expect(now).to_contain_text("Now")
    expect(page.locator(".head")).to_contain_text("You’re on chapter 1,127 of 2,387. 1,308 chapters ready to play.")


def test_a_book_added_from_a_later_chapter_counts_as_its_titles_do(page, site):
    server = _open(page, site, offset=400)
    expect(page.locator(".head")).to_contain_text("You’re on chapter 1,527 of 2,787.")
    expect(page.locator(".chapter.now .number")).to_have_text("1,527")
    jump = page.get_by_role("combobox", name="Jump to chapters")
    assert jump.locator("option").all_text_contents()[1] == "401 to 500"
    page.get_by_role("textbox", name="Jump to chapter number").fill("430")
    page.wait_for_function(f"({ON_SCREEN})()[0].number === '430'")
    page.get_by_role("button", name="More for chapter 430").click()
    page.get_by_role("button", name="Mark as read", exact=True).click()
    page.wait_for_function("document.querySelector('.chapter.read')")
    assert any(path.endswith("/listened/say/30") for method, path, _ in server.sent if method == "PUT")     # the server's own number


def test_a_note_and_the_player_say_the_same_number(page, site):
    Server(page, offset=400)
    page.route("**/api/novels/say/notes", lambda r: r.fulfill(json=[
        {"id": 1, "chapter_number": 30, "title": "", "body": "Who is this?", "shared": False, "mine": True, "author": "a@b"}]))
    page.goto(f"{site}/#/notes/say")
    expect(page.locator(".notes li")).to_contain_text("Chapter 430")
    expect(page.get_by_role("group", name="What the note is about")).to_contain_text("Chapter 1,527")
    page.goto(f"{site}/#/shelf")
    expect(page.locator(".current")).to_contain_text("Chapter 1,527 of 2,787")
    page.get_by_role("button", name="Resume").click()
    expect(page.locator(".player")).to_contain_text("Chapter 1,527, Strongest Abandoned Young Master")


def test_a_chapter_without_a_number_goes_by_its_title(page, site):
    """Against the real API: a notice between two chapters."""
    with site.deps.store.session() as s:
        work = next(w for w in s.works.list_works() if len(s.works.sections(w.id)) >= 3)
        first, notice, second = s.works.sections(work.id)[:3]
        before = {x.id: (x.title, x.title_translated) for x in s.works.sections(work.id)}
        for i, x in enumerate(s.works.sections(work.id)):
            title, english = ("通知", "A day off") if x.id == notice.id else (f"第{100 + i - (i > 1)}章 灯", f"Chapter {100 + i - (i > 1)}: The Lamp")
            s.works.con.execute("UPDATE sections SET title = ?, title_translated = ? WHERE id = ?", (title, english, x.id))
    try:
        page.goto(f"{site}/#/book/{work.id}")
        row = page.locator(".chapter", has_text="A day off")
        expect(row.locator(".number")).to_have_text("")
        expect(page.locator(".chapter .number").filter(has_text="101")).to_have_count(1)
        row.get_by_role("button", name="More for “A day off”").click()
        page.get_by_role("button", name="Add a note").click()
        expect(page.get_by_role("group", name="What the note is about")).to_contain_text("“A day off”")
    finally:
        with site.deps.store.session() as s:
            for id, titles in before.items():
                s.works.con.execute("UPDATE sections SET title = ?, title_translated = ? WHERE id = ?", (*titles, id))


def test_jumps_land_on_the_first_chapter_of_a_range_and_can_repeat(page, site):
    _open(page, site)
    jump = page.get_by_role("combobox", name="Jump to chapters")
    for start in (1101, 1, 2301, 1101, 1101):
        jump.select_option(str(start))
        page.wait_for_function(f"({ON_SCREEN})()[0].number === '{start}'")
        assert jump.input_value() == ""
        page.locator(".chapters").evaluate("(el) => { el.scrollTop += 700; }")


def test_typing_a_number_goes_to_that_chapter_or_the_next_that_exists(page, site):
    _open(page, site)
    box = page.get_by_role("textbox", name="Jump to chapter number")
    for typed, lands in (("1305", 1305), ("500", 501), ("2", 2), ("2001", 2001)):
        box.fill(typed)
        page.wait_for_function(f"({ON_SCREEN})()[0].number === '{lands}'")
    box.fill("99999")
    page.wait_for_function(f"({ON_SCREEN})().at(-1).at === {TOTAL}")


def test_long_scrolls_never_show_a_hole_and_draw_few_rows(page, site):
    server = _open(page, site)
    server.sent.clear()
    worst = page.evaluate("""async () => { const el = document.querySelector('.chapters'); let holes = 0, most = 0;
      for (const by of [900, -1500]) for (let i = 0; i < 60; i++) { el.scrollTop += by; await new Promise(requestAnimationFrame);
        const rows = [...document.querySelectorAll('.chapter')].map((r) => r.offsetTop).sort((a, b) => a - b); most = Math.max(most, rows.length);
        if (rows[0] > el.scrollTop || rows.at(-1) + 58 < Math.min(el.scrollTop + el.clientHeight, el.scrollHeight - 20)) holes++;
        if (rows.some((y, j) => j && y - rows[j - 1] !== 58)) holes++; }
      return { holes, most }; }""")
    assert worst["holes"] == 0 and worst["most"] < 60
    _top(page)
    assert len(server.sent) < 12                    # not one request per page flown past


def test_a_failed_chapter_offers_another_try_and_a_waiting_one_cannot_play(page, site):
    server = _open(page, site)
    row = page.locator(".chapter", has_text="Lantern 1130")
    expect(row).to_contain_text("Failed")
    row.locator(".open").click()
    page.get_by_role("button", name="Try this chapter again").click()
    expect(page.locator(".toast")).to_contain_text("will be translated and narrated again")
    assert ("POST", f"/api/novels/say/chapters/{number(1130)}/retry", None) in server.sent
    waiting = page.locator(".chapter", has_text="Lantern 1131")
    expect(waiting).to_contain_text("Not ready")
    expect(waiting.locator(".open")).to_be_disabled()


def test_marking_read_and_everything_before(page, site):
    server = _open(page, site)
    row = page.locator(".chapter", has_text="Lantern 1128")
    row.get_by_role("button", name="More for chapter").click()
    page.get_by_role("button", name="Mark as read").click()
    expect(row).to_contain_text("Read")
    server.read = [number(o) for o in range(1, 1128)]
    row.get_by_role("button", name="More for chapter").click()
    page.get_by_role("button", name="Mark everything before this as read").click()
    expect(page.locator(".chapter", has_text="Lantern 1127")).to_contain_text("Read")
    assert server.writes("listened-through") == [{"ordinal": 1127}]


def test_chapters_already_read_keep_their_place_in_the_list(page, site):
    server = Server(page)
    server.read = [number(o) for o in range(1, 1127)]
    page.goto(f"{site}/#/book/say")
    expect(page.locator(".chapter.now")).to_be_visible()
    page.wait_for_function("document.querySelectorAll('.chapter.read').length > 5")
    boxes = page.evaluate("""() => [...document.querySelectorAll('.chapter')].map((row) => {
        const [r, list] = [row, row.parentElement].map((e) => e.getBoundingClientRect());
        return [row.ariaPosInSet, r.top - list.top, r.left - list.left, r.width - list.width, r.height]; })""")
    assert boxes == [[at, (int(at) - 1) * 58, 0, 0, 58] for at, *_ in boxes]


def test_a_server_error_offers_another_try(page, site):
    page.route("**/api/**", lambda r: r.abort())
    page.goto(f"{site}/#/book/say")
    expect(page.get_by_role("alert")).to_contain_text("Can’t reach the server")
    page.unroute("**/api/**")
    Server(page)
    page.get_by_role("button", name="Try again").click()
    expect(page.locator(".chapter.now")).to_be_visible()


def test_the_book_page_and_its_menus_work_on_the_real_api(page, site):
    api = page.request
    page.goto(site)
    works = api.get(f"{site}/api/v2/library").json()
    work = max(works, key=lambda w: w["sections"])["work_id"]
    page.goto(f"{site}/#/book/{work}")
    rows = page.locator(".chapter .number")
    expect(rows.first).to_be_visible()

    def choose(name):
        page.get_by_role("button", name="More for this book").click()
        page.locator(".sheet").get_by_role("button", name=name, exact=True).click()

    choose("Tags")
    page.get_by_role("textbox", name="New tag of your own").fill("Slow  Burn")
    page.get_by_role("region", name="Only yours").get_by_role("button", name="Add", exact=True).click()
    expect(page.get_by_role("button", name="slow burn", pressed=True)).to_be_visible()
    page.keyboard.press("Escape")

    choose("Rename book")
    page.get_by_role("textbox", name="Title").fill("A New Name")
    page.get_by_role("button", name="Rename", exact=True).click()
    expect(page.get_by_role("heading", name="A New Name")).to_be_visible()

    page.get_by_role("combobox", name="Jump to chapters").select_option("21")
    menu = page.get_by_role("button", name=re.compile("More for chapter 21$"))
    menu.click()
    page.get_by_role("button", name="Mark everything before this as read").click()
    expect(page.locator(".toast")).to_contain_text("Everything before chapter 21")
    page.locator(".toast").click()                 # it covers the menu button until it is put away
    expect(page.locator(".toast")).to_have_count(0)
    assert set(range(1, 21)) & set(api.get(f"{site}/api/me").json()["listened"][work])

    choose("Remove from shelf")
    expect(page.locator(".toast")).to_contain_text("Removed. Your place is saved.")
    assert work not in [w["work_id"] for w in api.get(f"{site}/api/v2/library").json()]
    page.get_by_role("button", name="Undo").click()
    expect(page.get_by_role("heading", name="A New Name")).to_be_visible()
    entry = next(w for w in api.get(f"{site}/api/v2/library").json() if w["work_id"] == work)
    assert "slow burn" in entry["tags"]


def test_a_chapter_that_gets_ready_shows_without_leaving_the_page(page, site):
    page.clock.install()
    server = _open(page, site)
    waiting = page.locator(".chapter", has_text="Lantern 1131")
    expect(waiting.locator(".open")).to_be_disabled()
    server.sent.clear()
    page.clock.run_for(15_000)
    page.wait_for_timeout(200)
    assert [p for _, p, _ in server.sent] == ["/api/v2/works/say"]          # nothing new: one small question
    server.ready = {1131: "audio_ready"}
    page.clock.run_for(15_000)
    expect(waiting.locator(".open")).to_be_enabled()
    expect(page.locator(".head")).to_contain_text("1,309 chapters ready to play")
    page.get_by_role("button", name="Back").click()
    server.sent.clear()
    page.clock.run_for(60_000)
    assert "/api/v2/works/say" not in [p for _, p, _ in server.sent]


def test_rows_stay_in_reading_order_for_the_keyboard(page, site):
    _open(page, site)
    for by in (-300, 500, -3000, 200):
        page.locator(".chapters").evaluate("(el, by) => { el.scrollTop += by; }", by)
        page.wait_for_timeout(100)
        order = page.locator(".chapter").evaluate_all("(rows) => rows.map((r) => +r.getAttribute('aria-posinset'))")
        assert order == sorted(order)


def test_two_tags_tapped_quickly_are_both_kept(page, site):
    server = _open(page, site)
    page.get_by_role("button", name="More for this book").click()
    page.locator(".sheet").get_by_role("button", name="Tags", exact=True).click()
    server.hold = "/tags"
    box = page.get_by_role("textbox", name="New tag of your own")
    for tag in ("one", "two"):
        box.fill(tag)
        page.keyboard.press("Enter")
    page.wait_for_timeout(100)
    server.release()
    expect(page.get_by_role("button", name="two", pressed=True)).to_be_visible()
    assert server.tags == ["urban", "one", "two"]


def test_catalog_tags_and_own_tags_are_kept_apart(page, site):
    server = _open(page, site)
    page.locator(".quick").get_by_role("button", name="Tags").click()
    shared, own = page.get_by_role("region", name="In the catalog"), page.get_by_role("region", name="Only yours")
    expect(shared.get_by_role("button", pressed=True)).to_have_text(["chinese"])
    expect(own.get_by_role("button", pressed=True)).to_have_text(["urban"])
    shared.get_by_role("textbox").fill("cultivation")
    page.keyboard.press("Enter")
    expect(shared.get_by_role("button", name="cultivation", pressed=True)).to_be_visible()
    shared.get_by_role("button", name="chinese").click()
    expect(shared.get_by_role("button", name="chinese", pressed=False)).to_be_focused()
    assert server.writes("/tags") == [{"add": ["cultivation"]}, {"remove": ["chinese"]}]
    assert (server.catalog_tags, server.tags) == (["cultivation"], ["urban"])


def test_tags_of_a_book_made_private_can_still_be_taken_off(page, site):
    server = Server(page)
    server.work = {"visibility": "private"}
    page.goto(f"{site}/#/book/say")
    page.locator(".quick").get_by_role("button", name="Tags").click()
    shared = page.get_by_role("region", name="In the catalog")
    expect(shared).to_contain_text("Only you see these")
    shared.get_by_role("button", name="chinese").click()
    expect(shared.get_by_role("button", name="chinese", pressed=False)).to_be_visible()
    assert server.catalog_tags == []


def test_the_title_opens_the_page_the_book_came_from(page, site):
    _open(page, site)
    link = page.get_by_role("heading", level=1).get_by_role("link")
    assert link.get_attribute("href") == "https://www.books.example/say/?from=list"      # as it was added
    assert link.get_attribute("target") == "_blank" and "noreferrer" in link.get_attribute("rel")


@pytest.mark.parametrize("address", [None, "javascript:alert(1)"])
def test_a_title_without_a_web_address_is_no_link(page, site, address):
    server = Server(page)
    server.work = {"sources": [{"source": "upload", "url": "lantern.epub", "page_url": address}], "kind": "upload_epub"}
    page.goto(f"{site}/#/book/say")
    expect(page.get_by_role("heading", level=1)).to_be_visible()
    expect(page.locator(".head a")).to_have_count(0)
    expect(page.locator(".quick")).to_have_text("NotesTagsVoiceFixes")      # a file has no more chapters to get


def test_a_book_whose_chapters_could_not_be_fetched_offers_its_site(page, site):
    server = Server(page, at=None)
    server.work = {"sections": 0, "status_counts": {}, "acquire_state": "failed"}
    page.goto(f"{site}/#/book/say")
    button = page.get_by_role("link", name="Open original site")
    assert button.get_attribute("href") == "https://www.books.example/say/?from=list"
    expect(page.get_by_role("button", name="Start")).to_have_count(0)


@pytest.mark.parametrize("width", [320, 390, 900])
def test_the_bar_has_the_most_used_actions_and_they_fit(page, site, width):
    server = _open(page, site)
    page.set_viewport_size({"width": width, "height": 700})
    boxes = page.evaluate("""() => [...document.querySelectorAll('.bar button')].map((b) => {
        const r = b.getBoundingClientRect(), word = b.querySelector('span')?.getBoundingClientRect();
        return [r.left, r.right, r.width, r.height, word ? word.left : r.left, word ? word.right : r.right]; })""")
    assert len(boxes) == 6 and boxes[0][0] >= 0 and boxes[-1][1] <= width
    assert all(w >= 48 and h >= 48 for _, _, w, h, *_ in boxes)              # a finger can hit each one
    assert all(a[5] <= b[4] for a, b in zip(boxes, boxes[1:]))               # and no word runs into the next
    bar = page.locator(".quick")
    bar.get_by_role("button", name="Tags").click()
    expect(page.get_by_role("button", name="urban", pressed=True)).to_be_visible()
    page.keyboard.press("Escape")
    bar.get_by_role("button", name="Get more chapters").click()
    page.get_by_role("textbox", name="How many more").fill("5")
    page.get_by_role("button", name="Get chapters").click()
    expect(page.locator(".toast")).to_contain_text("Getting more chapters")
    assert any(m == "POST" and "say" in p for m, p, _ in server.sent)
    page.locator(".toast").click()                 # it covers the bar until it is put away
    bar.get_by_role("button", name="Notes").click()
    page.wait_for_url("**/#/notes/say")


def test_beside_the_chapters_the_menu_has_them_all(page, site):
    _open(page, site)
    page.set_viewport_size({"width": 1440, "height": 900})
    expect(page.locator(".quick")).to_be_hidden()
    page.get_by_role("button", name="More for this book").click()
    for name in ("Notes", "Tags", "Voice", "Word fixes", "Get more chapters"):
        expect(page.locator(".sheet").get_by_role("button", name=name, exact=True)).to_be_visible()


def test_the_untranslated_title_is_shown_and_can_be_copied(page, site):
    page.context.grant_permissions(["clipboard-read", "clipboard-write"], origin=str(site))
    _open(page, site)
    page.locator(".head").get_by_role("button", name="最強棄少").click()
    expect(page.locator(".toast")).to_contain_text("Original title copied")
    assert page.evaluate("navigator.clipboard.readText()") == "最強棄少"


def test_a_book_without_another_title_shows_only_its_own(page, site):
    server = Server(page)
    server.work = {"original_title": None}
    page.goto(f"{site}/#/book/say")
    expect(page.get_by_role("heading", level=1)).to_be_visible()
    expect(page.locator(".untranslated")).to_have_count(0)


def test_a_long_untranslated_title_wraps_within_its_column(page, site):
    page.set_viewport_size({"width": 320, "height": 640})
    server = Server(page)
    server.work = {"original_title": "都覺醒惡魔法則了你契約螞蟻然後整個世界都開始害怕你的螞蟻大軍"}
    page.goto(f"{site}/#/book/say")
    title = page.locator(".untranslated")
    expect(title).to_be_visible()
    assert title.evaluate("(el) => el.scrollWidth <= el.clientWidth")
    expect(title.locator(".ending")).to_contain_text("大軍")
    assert len(title.locator(".ending").inner_text().strip()) == 2
