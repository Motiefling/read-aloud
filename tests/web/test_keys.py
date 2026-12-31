"""Going from sentence to sentence, by key and by button."""

import pytest

from .made_up import Server, until

sync_api = pytest.importorskip("playwright.sync_api")
expect = sync_api.expect
NOW = "main.read-along [aria-current]"
PLAYER = "import('/js/player/player.js').then((m) => %s)"


def _open(page, site, screen="read", timed=True, **kw):
    server = Server(page, **kw)
    server.timed = timed
    page.goto(f"{site}/#/{screen}")
    until(page, PLAYER % "m.player.position >= 848")
    return server


def _is_at(page, seconds):
    until(page, PLAYER % f"Math.abs(m.player.position - {seconds}) < 0.5")


def test_arrows_go_to_the_next_and_the_previous_sentence(page, site):
    _open(page, site, position=853)                       # 5 s into sentence 106
    page.keyboard.press("ArrowRight")
    _is_at(page, 856)
    page.keyboard.press("ArrowRight")
    _is_at(page, 864)
    expect(page.locator(NOW)).to_contain_text("Sentence 108 ")
    page.keyboard.press("ArrowLeft")                      # at its start: the one before
    _is_at(page, 856)


def test_the_previous_one_first_starts_this_one_again(page, site):
    _open(page, site, position=853, speed=1)
    page.get_by_role("button", name="Previous sentence").click()
    _is_at(page, 848)
    page.get_by_role("button", name="Previous sentence").click()
    _is_at(page, 840)
    page.get_by_role("button", name="Next sentence").click()
    _is_at(page, 848)


def test_after_a_tap_on_a_sentence_the_arrows_move_the_voice(page, site):
    _open(page, site)
    page.get_by_text("Sentence 109 ").click()
    _is_at(page, 872)
    page.keyboard.press("ArrowRight")
    _is_at(page, 880)


def test_space_and_the_brackets(page, site):
    _open(page, site, screen="player")
    page.keyboard.press(" ")
    until(page, PLAYER % "m.player.playing")
    page.keyboard.press(" ")
    until(page, PLAYER % "!m.player.playing")
    page.keyboard.press("]")
    until(page, PLAYER % "m.player.speed === 2.1")
    page.keyboard.press("[")
    page.keyboard.press("[")
    until(page, PLAYER % "m.player.speed === 1.9")
    page.get_by_role("button", name="Play", exact=True).focus()
    page.keyboard.press(" ")                              # presses the button, once
    until(page, PLAYER % "m.player.playing")


def test_typing_is_left_alone(page, site):
    _open(page, site, screen="player")
    page.evaluate("document.body.append(Object.assign(document.createElement('input'), { id: 'typed' }))")
    page.locator("#typed").focus()
    page.keyboard.type("a [b]")
    assert page.locator("#typed").input_value() == "a [b]"
    assert page.evaluate(PLAYER % "!m.player.playing && m.player.speed === 2")


def test_without_sentence_times_the_arrows_go_15_seconds(page, site):
    _open(page, site, timed=False)
    page.locator("article span").first.wait_for()
    page.keyboard.press("ArrowRight")
    _is_at(page, 863)
