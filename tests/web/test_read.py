"""Read along: the sentence that is heard is marked, and a tap goes to another one."""

import re

import pytest

from .made_up import Server, until
from .test_player import _resume

sync_api = pytest.importorskip("playwright.sync_api")
expect = sync_api.expect
NOW = "main.read-along [aria-current]"
IN_VIEW = """() => { const [b, s] = ['.read-along .text', '.read-along [aria-current]'].map((q) => document.querySelector(q).getBoundingClientRect());
  return s.top >= b.top && s.bottom <= b.bottom; }"""


def _open(page, site, **kw):
    server = Server(page, **kw)
    page.goto(f"{site}/#/read")
    return server


def _seconds(page):
    return page.evaluate("import('/js/player/player.js').then((m) => m.player.position)")


def test_it_opens_from_the_player_at_the_sentence_being_heard(page, site):
    _resume(page, site)
    page.get_by_role("button", name="Read along").click()
    expect(page.locator(NOW)).to_contain_text("Sentence 106 ")
    page.wait_for_function(IN_VIEW)
    expect(page.locator(NOW)).to_contain_text("Sentence 107 ")          # 8 s of audio at 2x
    expect(page.locator(NOW)).to_have_count(1)
    page.get_by_role("button", name="Close read along").click()
    expect(page.locator("main.player")).to_be_visible()
    expect(page.get_by_role("button", name="Pause")).to_be_visible()


def test_a_tap_goes_to_that_sentence(page, site):
    _open(page, site)
    page.get_by_text("Sentence 109 ").click()
    expect(page.locator(NOW)).to_contain_text("Sentence 109 ")
    until(page, "import('/js/player/player.js').then((m) => Math.abs(m.player.position - 872) < 1)")


def test_scrolling_away_stops_following_until_asked(page, site):
    _open(page, site)
    expect(page.locator(NOW)).to_be_visible()
    page.wait_for_function(IN_VIEW)
    page.wait_for_timeout(500)
    page.locator(".read-along .text").hover()
    page.mouse.wheel(0, -3000)
    back = page.get_by_role("button", name="Back to the voice")
    expect(back).to_be_visible()
    page.get_by_role("button", name="Forward 15 seconds").click()
    expect(page.locator(NOW)).to_contain_text("Sentence 107 ")
    page.wait_for_timeout(400)
    assert not page.evaluate(IN_VIEW)
    back.click()
    page.wait_for_function(IN_VIEW)
    expect(back).to_be_hidden()


def test_the_keyboard_goes_from_sentence_to_sentence(page, site):
    _open(page, site)
    now = page.locator(NOW)
    expect(now).to_contain_text("Sentence 106 ")
    expect(page.locator("article [tabindex='0']")).to_have_count(1)
    now.focus()
    page.keyboard.press("ArrowRight")
    page.keyboard.press("ArrowRight")
    target = page.get_by_role("button", name="Sentence 108 ")
    expect(target).to_be_focused()
    expect(now).to_contain_text("Sentence 106 ")
    page.keyboard.press(" ")
    expect(now).to_contain_text("Sentence 108 ")
    expect(page.get_by_role("button", name="Back to the voice")).to_be_hidden()
    page.keyboard.press("ArrowLeft")
    page.keyboard.press("Enter")
    expect(now).to_contain_text("Sentence 107 ")


def test_dragging_the_scrollbar_stops_following(page, site):
    _open(page, site)
    expect(page.locator(NOW)).to_be_visible()
    page.add_style_tag(content=".read-along .text { border-right: 20px solid; }")      # stands where a scrollbar is; the test browser hides them
    box = page.locator(".read-along .text").bounding_box()
    page.mouse.click(box["x"] + 5, box["y"] + 200)
    expect(page.get_by_role("button", name="Back to the voice")).to_be_hidden()
    page.mouse.click(box["x"] + box["width"] - 8, box["y"] + 200)
    expect(page.get_by_role("button", name="Back to the voice")).to_be_visible()


def test_the_next_chapter_brings_its_own_text(page, site):
    server = _open(page, site, position=0, audio_s=2)
    expect(page.get_by_role("heading", name="Lantern 1126")).to_be_visible()
    page.get_by_role("button", name="Play", exact=True).click()
    expect(page.get_by_role("heading", name="Lantern 1127")).to_be_visible()
    assert [p for _, p, _ in server.sent if p.endswith("/text")][:2] == ["/api/v2/sections/s1126/text", "/api/v2/sections/s1127/text"]


def test_without_times_the_text_still_shows(page, site):
    server = Server(page)
    server.timed = False
    page.goto(f"{site}/#/read")
    expect(page.locator("article")).to_contain_text("narrated without sentence times")
    expect(page.locator(NOW)).to_have_count(0)
    before = _seconds(page)
    page.locator("article span").nth(1).click()
    assert _seconds(page) == before


@pytest.mark.parametrize("status, title", [(404, "The text of this chapter isn’t there"), (503, "Can’t reach the server")])
def test_what_went_wrong_and_try_again(page, site, status, title):
    Server(page)
    page.route("**/text", lambda r: r.fulfill(status=status, json={}))
    page.goto(f"{site}/#/read")
    expect(page.get_by_role("heading", name=title)).to_be_visible()
    page.unroute("**/text")
    page.get_by_role("button", name="Try again").click()
    expect(page.locator(NOW)).to_be_visible()


def test_beside_the_player_it_has_no_bar_of_its_own(page, site):
    page.set_viewport_size({"width": 1440, "height": 900})
    Server(page)
    page.goto(site)
    tool = page.get_by_role("complementary", name="Player").get_by_role("button", name="Read along")
    tool.click()
    expect(page.locator(NOW)).to_be_visible()
    expect(page.locator(".reading")).to_be_hidden()
    tool.click()
    expect(page).to_have_url(re.compile(r"/(#/shelf)?$"))


def test_what_a_stop_point_left_out_can_be_read_at_the_end(page, site):
    server = Server(page)
    server.left_out = {"stop": "PS:", "lang": "zh", "paragraphs": ["PS：謝謝大家。", "明天還有一更。"]}
    page.goto(f"{site}/#/read")
    note = page.locator(".left-out")
    expect(note).to_contain_text("going by the stop point “PS:”")
    expect(page.get_by_text("明天還有一更。")).to_be_hidden()
    note.locator("summary").click()
    expect(page.get_by_text("明天還有一更。")).to_be_visible()
    assert note.locator("p").first.get_attribute("lang") == "zh"
