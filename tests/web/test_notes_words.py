"""Notes and word fixes, against the real server."""

import re

import pytest

from tests.characterization.fixture_data import USER_A

sync_api = pytest.importorskip("playwright.sync_api")
expect = sync_api.expect


@pytest.fixture
def book(page, site):
    """A book whose chapters have numbers, without notes or fixes of this user."""
    work = max(page.request.get(f"{site}/api/v2/works").json(), key=lambda w: w["sections"])["id"]
    for n in page.request.get(f"{site}/api/novels/{work}/notes").json():
        if n["mine"]:
            page.request.delete(f"{site}/api/notes/{n['id']}")
    for kind in ("pre", "post"):
        for r in page.request.get(f"{site}/api/novels/{work}/replacements/{kind}").json():
            page.request.delete(f"{site}/api/replacements/{kind}/{r['id']}")
    return work


def _notes(page, site, book):
    return [(n["chapter_number"], n["body"], n["shared"]) for n in page.request.get(f"{site}/api/novels/{book}/notes").json() if n["mine"]]


def _fixes(page, site, book, kind="pre"):
    return {(r["find_text"], r["replace_text"], r["is_global"]) for r in page.request.get(f"{site}/api/novels/{book}/replacements/{kind}").json()}


def test_write_change_and_delete_a_note(page, site, book):
    page.goto(f"{site}/#/notes/{book}/2")
    expect(page.get_by_role("button", name="Chapter 2", exact=True)).to_have_attribute("aria-pressed", "true")
    page.get_by_label("New note").fill("Who is Shen?\nThe one with the <b>lantern</b>.")
    page.get_by_role("button", name="Save note").click()
    mine = page.locator(".notes li", has_text="Who is Shen?")
    expect(mine).to_contain_text("<b>lantern</b>")
    expect(mine).to_contain_text("Chapter 2")
    expect(page.get_by_label("New note")).to_have_value("")
    mine.get_by_role("button", name="Edit").click()
    form = page.locator(".notes li form")
    form.get_by_role("textbox").fill("Shen mends watches.")
    form.get_by_role("button", name="The whole book").click()
    form.get_by_label("Everybody can read it").check()
    form.get_by_role("button", name="Save").click()
    mine = page.locator(".notes li", has_text="Shen mends watches.")
    expect(mine).to_contain_text("The whole book, shared")
    assert _notes(page, site, book) == [(None, "Shen mends watches.", True)]
    mine.get_by_role("button", name="Delete").click()
    expect(mine).to_have_count(0)
    page.get_by_role("button", name="Undo").click()
    expect(mine).to_be_visible()
    assert _notes(page, site, book) == [(None, "Shen mends watches.", True)]


def test_a_note_someone_else_shares_can_only_be_read(page, site, book):
    page.route("**/api/novels/*/notes", lambda r: r.fulfill(json=[{
        "id": "x", "novel_id": book, "chapter_number": 2, "title": "The box", "body": "Again.", "shared": True, "mine": False, "author": "sam@example.com"}]))
    page.goto(f"{site}/#/notes/{book}")
    note = page.locator(".notes li")
    expect(note).to_contain_text("Chapter 2, from sam")
    expect(note.get_by_role("button")).to_have_count(0)


def test_a_note_that_was_not_saved_is_still_there(page, site, book):
    page.goto(f"{site}/#/notes/{book}")
    page.get_by_label("New note").fill("Half a thought")
    page.route("**/api/novels/*/notes", lambda r: r.fulfill(status=503) if r.request.method == "POST" else r.fallback())
    page.get_by_role("button", name="Save note").click()
    expect(page.locator(".toast")).to_contain_text("Can’t reach the server")
    page.evaluate("location.hash = '#/shelf'")
    expect(page.get_by_role("heading", name="Your shelf")).to_be_visible()
    page.evaluate(f"location.hash = '#/notes/{book}'")
    expect(page.get_by_label("New note")).to_have_value("Half a thought")


def _card(page, text):
    return page.locator(".fix").filter(has=page.locator(f'input[value="{text}"]'))


def _add(page, find, use, every=False):
    page.get_by_role("button", name="Add a fix").click()
    form = page.locator("form.fix")
    form.get_by_label(re.compile("^Find")).fill(find)
    form.get_by_label("Use instead").fill(use)
    if every:
        form.get_by_label("Use in every book").check()
    form.get_by_role("button", name="Save fix").click()
    expect(_card(page, find)).to_be_visible()


def test_a_fix_is_added_changed_and_deleted_by_clearing_it(page, site, book):
    page.goto(f"{site}/#/words/{book}")
    expect(page.get_by_text("No fixes yet.")).to_be_visible()
    _add(page, "沈師傅", "Master Shen")
    assert _fixes(page, site, book) == {("沈師傅", "Master Shen", False)}
    use = _card(page, "沈師傅").get_by_label("Use instead")
    use.fill("Uncle Shen")
    use.press("Tab")
    expect(page.locator(".toast")).to_contain_text("Saved")
    assert _fixes(page, site, book) == {("沈師傅", "Uncle Shen", False)}
    find = _card(page, "沈師傅").get_by_label("Find in the original")
    find.fill("")
    find.press("Tab")
    expect(page.locator(".fix")).to_have_count(0)
    assert _fixes(page, site, book) == set()
    page.get_by_role("button", name="Undo").click()
    expect(_card(page, "沈師傅")).to_be_visible()
    assert _fixes(page, site, book) == {("沈師傅", "Uncle Shen", False)}


def test_a_fix_moves_between_one_book_and_every_book(page, site, book):
    page.goto(f"{site}/#/words/{book}")
    page.get_by_role("button", name="Pronunciation").click()
    _add(page, "Shen", "Shun")
    every = _card(page, "Shen").get_by_label("Use in every book")
    for on in (True, False):
        with page.expect_response(lambda r: "/replacements/" in r.url and r.request.method == ("PATCH" if on else "DELETE")):
            every.set_checked(on)
        assert _fixes(page, site, book, "post") == {("Shen", "Shun", on)}
        page.wait_for_timeout(50)
    assert _fixes(page, site, book) == set(), "the other kind has none"


def test_from_the_settings_only_fixes_for_every_book(page, site, book):
    page.request.post(f"{site}/api/novels/{book}/replacements/pre", data={"find_text": "甲", "replace_text": "A"})
    page.goto(f"{site}/#/words")
    expect(page.get_by_text("These work in every book")).to_be_visible()
    _add(page, "道友", "fellow Daoist")
    expect(page.locator(".fix")).to_have_count(1)
    expect(page.get_by_label("Use in every book")).to_have_count(0)
    assert ("道友", "fellow Daoist", True) in _fixes(page, site, book)


def test_a_change_is_saved_when_the_page_is_left_at_once(page, site, book):
    page.request.post(f"{site}/api/novels/{book}/replacements/pre", data={"find_text": "甲", "replace_text": "A"})
    page.goto(f"{site}/#/words/{book}")
    _card(page, "甲").get_by_label("Use instead").fill("Jia")
    with page.expect_response(lambda r: r.request.method == "PATCH"):
        page.evaluate("location.hash = '#/shelf'")
    assert _fixes(page, site, book) == {("甲", "Jia", False)}


def test_a_change_that_fails_can_be_tried_again(page, site, book):
    page.request.post(f"{site}/api/novels/{book}/replacements/pre", data={"find_text": "甲", "replace_text": "A"})
    page.goto(f"{site}/#/words/{book}")
    page.route("**/api/replacements/**", lambda r: r.fulfill(status=503))
    find = _card(page, "甲").get_by_label("Find in the original")
    find.fill("")
    find.press("Tab")
    expect(page.locator(".toast")).to_contain_text("Can’t reach the server")
    expect(find).to_have_value("甲")
    assert _fixes(page, site, book) == {("甲", "A", False)}


def test_the_other_kind_and_back_shows_what_was_just_typed(page, site, book):
    page.request.post(f"{site}/api/novels/{book}/replacements/pre", data={"find_text": "甲", "replace_text": "A"})
    page.goto(f"{site}/#/words/{book}")
    use = _card(page, "甲").get_by_label("Use instead")
    held = []
    page.route("**/api/replacements/**", lambda r: held.append(r))
    use.fill("Jia")
    page.get_by_role("button", name="Pronunciation").click()
    page.get_by_role("button", name="Translation").click()
    page.wait_for_timeout(200)
    held[0].continue_()
    expect(_card(page, "甲").get_by_label("Use instead")).to_have_value("Jia")


def test_a_fix_that_could_not_be_narrowed_leaves_nothing_behind(page, site, book):
    page.request.post(f"{site}/api/novels/{book}/replacements/pre", data={"find_text": "甲", "replace_text": "A", "is_global": True})
    page.goto(f"{site}/#/words/{book}")
    refused = []

    def once(route):
        if route.request.method == "DELETE" and not refused:
            refused.append(route.fulfill(status=503))
        else:
            route.continue_()

    page.route("**/api/replacements/**", once)
    every = _card(page, "甲").get_by_label("Use in every book")
    with page.expect_response(lambda r: r.request.method == "DELETE" and r.ok):
        every.click()
    expect(every).to_be_checked()
    assert [(r["find_text"], r["is_global"]) for r in page.request.get(f"{site}/api/novels/{book}/replacements/pre").json()] == [("甲", True)]


def test_the_book_menu_and_chapter_menu_lead_here(page, site, book):
    page.goto(f"{site}/#/book/{book}")
    page.get_by_role("button", name="More for this book").click()
    page.get_by_role("button", name="Word fixes").click()
    expect(page).to_have_url(re.compile(f"#/words/{book}$"))
    page.get_by_role("button", name="Back").click()
    page.locator(".chapter .icon-btn").first.click()
    page.get_by_role("button", name="Add a note").click()
    expect(page).to_have_url(re.compile(rf"#/notes/{book}/\d+$"))
    assert USER_A not in page.content()


@pytest.fixture
def guessed(site, book):
    from readaloud.core.ports.rules import Guess
    with site.deps.store.session() as s:
        section = s.works.sections_page(book, 0, 1)[1][0].id
        s.rules.save_guesses(section, [Guess("沈燈影", 7, "只見沈燈影提起燈", "only saw Shadow Lantern pick up"), Guess("守夜人", 1, "他是守夜人", "he was a guard")],
                             "2026-01-01 00:00:00")
    yield book
    with site.deps.store.session() as s:
        s.rules.save_guesses(section, [], "2026-01-01 00:00:00")
        s.con.execute("DELETE FROM hidden_guesses")


def test_a_guessed_word_gets_a_fixed_translation(page, site, guessed):
    page.goto(f"{site}/#/words/{guessed}")
    guess = page.locator(".guess", has_text="沈燈影")
    expect(guess).to_contain_text("7 times in 1 chapter")
    expect(guess).to_contain_text("only saw Shadow Lantern pick up")
    guess.get_by_role("button", name="Fix it").click()
    expect(guess.get_by_label("Find in the original")).to_have_value("沈燈影")
    expect(guess.get_by_label("Use instead")).to_be_focused()
    guess.get_by_label("Use instead").fill("Shen Dengying")
    guess.get_by_role("button", name="Save fix").click()
    expect(page.locator(".guess")).to_have_count(1)
    expect(_card(page, "沈燈影")).to_be_visible()
    assert _fixes(page, site, guessed) >= {("沈燈影", "Shen Dengying", False)}


def test_a_guessed_word_can_be_taken_off_the_list(page, site, guessed):
    page.goto(f"{site}/#/words/{guessed}")
    guess = page.locator(".guess", has_text="守夜人")
    guess.get_by_role("button", name="Not needed").click()
    expect(page.locator(".guess")).to_have_count(1)
    page.get_by_role("button", name="Undo").click()
    expect(guess).to_be_visible()


def test_without_guesses_only_the_fixes_are_shown(page, site, book):
    with page.expect_response("**/guesses"):
        page.goto(f"{site}/#/words/{book}")
    expect(page.get_by_role("button", name="Add a fix")).to_be_visible()
    expect(page.get_by_text("Guessed words")).to_be_hidden()


def test_a_stop_point_has_one_box_and_usual_ones_to_pick(page, site, book):
    page.goto(f"{site}/#/words/{book}")
    page.get_by_role("button", name="Stop points").click()
    expect(page.get_by_text("No stop points yet.")).to_be_visible()
    page.get_by_role("button", name="Add a stop point").click()
    form = page.locator("form.fix")
    expect(form.get_by_label("Use instead")).to_have_count(0)
    form.get_by_role("button", name="-----").click()
    form.get_by_role("button", name="Save").click()
    box = _card(page, "-----").get_by_label("Stop at a paragraph that starts with")
    expect(box).to_be_visible()
    stops = lambda: [(x["text"], x["work_id"]) for x in page.request.get(f"{site}/api/v2/stop-points?work_id={book}").json()]
    assert stops() == [("-----", book)]
    for on, whose in ((True, None), (False, book)):
        with page.expect_response(lambda r: "/stop-points/" in r.url and r.request.method == ("PATCH" if on else "DELETE")):
            _card(page, "-----").get_by_label("Use in every book").set_checked(on)
        assert stops() == [("-----", whose)]
        page.wait_for_timeout(50)
    box.fill("")
    box.press("Tab")
    expect(page.locator(".fix")).to_have_count(0)
    assert stops() == []
    page.get_by_role("button", name="Undo").click()
    expect(_card(page, "-----")).to_be_visible()
