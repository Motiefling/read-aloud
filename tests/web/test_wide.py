"""Wide windows: the menu on the left, and the player beside every screen."""

import re

import pytest

from .made_up import Server
from .test_player import PLAYER, _now
from .test_shelf import _shelf, _titles

sync_api = pytest.importorskip("playwright.sync_api")
expect = sync_api.expect


@pytest.fixture
def desk(page):
    page.set_viewport_size({"width": 1440, "height": 900})
    return page


def _dock(page):
    return page.get_by_role("complementary", name="Player")


def test_the_last_book_waits_in_the_player_and_plays_without_leaving_the_shelf(desk, site):
    server = Server(desk)
    desk.goto(site)
    expect(_dock(desk)).to_contain_text("Lantern 1126")
    expect(desk.get_by_role("button", name="Resume")).to_have_count(0)      # the player has that button here
    expect(desk.locator(".books h3")).to_have_text(["Strongest Abandoned Young Master"])
    assert server.writes("/progress") == []
    _dock(desk).get_by_role("button", name="Play", exact=True).click()
    expect(_dock(desk).get_by_role("button", name="Pause")).to_be_visible()
    expect(desk.get_by_role("heading", name="Your shelf")).to_be_visible()


def test_it_plays_on_undisturbed_from_screen_to_screen(desk, site):
    Server(desk)
    desk.goto(f"{site}/#/book/say")
    desk.locator(".chapter", has_text="Lantern 1128").locator(".open").click()
    expect(_dock(desk)).to_contain_text("Lantern 1128")
    expect(desk).to_have_url(re.compile("book/say"))
    desk.evaluate("document.querySelector('.dock .player').marked = true")
    for screen in ("Catalog", "Queue", "Shelf"):
        desk.get_by_role("link", name=screen).click()
        expect(desk.get_by_role("link", name=screen)).to_have_attribute("aria-current", "page")
    assert desk.evaluate("document.querySelector('.dock .player').marked"), "drawn once"
    expect(_dock(desk).get_by_role("button", name="Pause")).to_be_visible()


def test_the_book_page_can_pause_and_play(desk, site):
    Server(desk)
    desk.goto(f"{site}/#/book/say")
    head = desk.locator(".head")
    head.get_by_role("button", name="Resume").click()
    head.get_by_role("button", name="Pause").click()
    expect(head.get_by_role("button", name="Resume")).to_be_visible()
    assert _now(desk) == ["say", "s1126"]


def test_removing_the_book_that_plays_empties_the_player(desk, site):
    Server(desk)
    desk.goto(f"{site}/#/book/say")
    expect(_dock(desk)).to_contain_text("Lantern 1126")
    desk.get_by_role("button", name="More for this book").click()
    desk.get_by_role("button", name="Remove from shelf").click()
    expect(_dock(desk)).to_contain_text("Nothing is playing")


def test_an_empty_shelf_has_an_empty_player(desk, site):
    _shelf(desk, site, books=[])
    expect(_dock(desk)).to_contain_text("Nothing to play yet")


def test_changing_the_width_moves_the_player(desk, site):
    Server(desk)
    desk.goto(site)
    expect(_dock(desk)).to_contain_text("Lantern 1126")
    desk.set_viewport_size({"width": 390, "height": 844})
    expect(_dock(desk)).to_have_count(0)
    expect(desk.get_by_role("button", name="Resume")).to_be_visible()
    assert _titles(desk) == []
    desk.get_by_role("button", name="Resume").click()
    expect(desk.locator("main.player")).to_be_visible()
    desk.set_viewport_size({"width": 1440, "height": 900})
    expect(desk.get_by_role("heading", name="Your shelf")).to_be_visible()
    expect(_dock(desk).get_by_role("button", name="Pause")).to_be_visible()


def test_a_phone_loads_nothing_for_a_player_it_does_not_show(page, site):
    Server(page)
    page.goto(site)
    expect(page.get_by_role("button", name="Resume")).to_be_visible()
    page.wait_for_timeout(300)
    assert page.evaluate(PLAYER % "player.section") is None


@pytest.mark.parametrize("width", [720, 820, 1099, 1100, 1319, 1320, 1920])
@pytest.mark.parametrize("screen", ["shelf", "book/say", "catalog", "queue", "you", "notes/say", "words/say", "read"])
def test_nothing_is_cut_off(page, site, width, screen):
    page.set_viewport_size({"width": width, "height": 800})
    Server(page)
    page.goto(f"{site}/#/{screen}")
    page.wait_for_timeout(250)
    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
    main = page.locator("main")
    assert not page.locator(".notice[role=alert]").count(), "it loaded"
    assert main.evaluate("(el) => el.scrollWidth <= el.clientWidth"), "sideways scrolling"
    assert main.bounding_box()["width"] >= 480


NEWER = {"section_id": "s1200", "number": 1200, "position_s": 300, "speed": 2, "block_id": None, "updated_at": "2026-12-31"}


def test_a_paused_player_follows_a_newer_place_from_another_device(desk, site):
    server = Server(desk)
    desk.goto(site)
    expect(_dock(desk)).to_contain_text("Lantern 1126")
    place = server.progress
    desk.route("**/library/say/progress", lambda r: r.fulfill(json=place))
    desk.evaluate("window.dispatchEvent(new Event('focus'))")
    desk.wait_for_timeout(300)
    assert _now(desk) == ["say", "s1126"]
    place = NEWER
    desk.evaluate("window.dispatchEvent(new Event('focus'))")
    expect(_dock(desk)).to_contain_text("Lantern 1200")
    expect(_dock(desk).get_by_role("button", name="Play", exact=True)).to_be_visible()
    desk.wait_for_function("document.querySelector('.dock input[type=range]').value === '300'")
    assert server.writes("/progress") == []


def test_a_playing_player_is_left_alone(desk, site):
    Server(desk)
    desk.goto(site)
    _dock(desk).get_by_role("button", name="Play", exact=True).click()
    expect(_dock(desk).get_by_role("button", name="Pause")).to_be_visible()
    desk.route("**/library/say/progress", lambda r: r.fulfill(json=NEWER))
    desk.evaluate("window.dispatchEvent(new Event('focus'))")
    desk.wait_for_timeout(300)
    assert _now(desk) == ["say", "s1126"]


def test_pressing_play_wins_from_a_newer_place_that_is_still_loading(desk, site):
    server = Server(desk)
    desk.goto(site)
    expect(_dock(desk)).to_contain_text("Lantern 1126")
    desk.wait_for_function(PLAYER % "player.playing === false")
    desk.route("**/library/say/progress", lambda r: r.fulfill(json=NEWER) if r.request.method == "GET" else r.fulfill(json={}))
    server.hold = "/sections/s1200$"
    with desk.expect_request("**/sections/s1200"):
        desk.evaluate("window.dispatchEvent(new Event('focus'))")
    _dock(desk).get_by_role("button", name="Play", exact=True).click()
    expect(_dock(desk).get_by_role("button", name="Pause")).to_be_visible()
    server.release()
    desk.wait_for_timeout(300)
    assert _now(desk) == ["say", "s1126"]
    expect(_dock(desk).get_by_role("button", name="Pause")).to_be_visible()
