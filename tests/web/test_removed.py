"""Taking chapters that are no chapters out of one's own list (D56)."""

import re

import pytest

from .made_up import TOTAL, Server
from .test_skipped import _row, book  # noqa: F401

sync_api = pytest.importorskip("playwright.sync_api")
expect = sync_api.expect


def _open(page, site, suggested=(), removed=(), **kw):
    server = Server(page, **kw)
    server.suggested, server.removed = set(suggested), set(removed)
    page.goto(f"{site}/#/book/say")
    expect(page.locator(".chapter.now" if server.progress and server.progress["section_id"][1:] not in map(str, removed) else ".chapter .title").first).to_be_visible()
    return server


def _chapter(page, ordinal):
    return page.locator(".chapter").filter(has=page.locator(".title", has_text=re.compile(rf"Lantern {ordinal}$")))


def _menu(page, ordinal, name):
    _chapter(page, ordinal).get_by_role("button", name="More for").click()
    page.get_by_role("button", name=name, exact=True).click()


def test_one_is_removed_and_put_back_by_undo(page, site):
    server = _open(page, site)
    _menu(page, 1128, "Remove this chapter")
    expect(page.locator(".toast")).to_contain_text("Removed chapter 1,129, only for you")
    expect(_chapter(page, 1128)).to_have_count(0)
    expect(_chapter(page, 1127)).to_be_in_viewport()                   # the list stayed where it was
    expect(page.locator(".skipped")).to_contain_text("1 chapter removed")
    page.get_by_role("button", name="Undo").click()
    expect(_chapter(page, 1128)).to_have_count(1)
    expect(page.locator(".skipped")).to_have_count(0)
    assert server.writes("/removed") == [{"remove": ["s1128"], "keep": []}, {"keep": ["s1128"]}]


def test_several_are_ticked_in_the_list(page, site):
    server = _open(page, site)
    _menu(page, 1127, "Remove several chapters")
    bar = page.get_by_role("group", name="Remove chapters")
    expect(bar).to_contain_text("1 chapter ticked")
    _chapter(page, 1129).get_by_role("checkbox").check()
    expect(bar).to_contain_text("2 chapters ticked")
    _chapter(page, 1129).get_by_role("checkbox").press("Space")        # still has the focus
    expect(bar).to_contain_text("1 chapter ticked")
    _chapter(page, 1129).get_by_role("checkbox").check()
    page.wait_for_timeout(100)
    bar.get_by_role("button", name="Remove").click()
    expect(page.locator(".toast")).to_contain_text("Removed 2 chapters, only for you")
    expect(page.get_by_role("checkbox")).to_have_count(0)
    expect(_chapter(page, 1129)).to_have_count(0)
    assert server.removed == {1127, 1129}


def test_ticking_can_be_cancelled(page, site):
    server = _open(page, site)
    page.get_by_role("button", name="More for this book").click()
    page.get_by_role("button", name="Remove chapters").click()
    bar = page.get_by_role("group", name="Remove chapters")
    expect(bar.get_by_role("button", name="Remove")).to_be_disabled()
    _chapter(page, 1127).get_by_role("checkbox").check()
    bar.get_by_role("button", name="Cancel").click()
    expect(page.get_by_role("checkbox")).to_have_count(0)
    expect(_chapter(page, 1127).get_by_role("button", name="More for")).to_be_visible()
    assert not server.writes("/removed")


def test_likely_notes_are_looked_at_and_removed_together(page, site):
    server = _open(page, site, suggested=[30, 60, 90])
    expect(page.locator(".skipped")).to_contain_text("3 chapters may be author’s notes")
    page.get_by_role("button", name="Look at likely").click()
    sheet = page.get_by_role("dialog", name="Probably not chapters")
    expect(sheet).to_contain_text("under a minute")
    sheet.get_by_role("checkbox").nth(1).uncheck()
    sheet.get_by_role("button", name="Remove 2 chapters").click()
    expect(page.locator(".skipped")).to_have_text("2 chapters removedShow")
    assert server.writes("/removed") == [{"remove": ["s30", "s90"], "keep": ["s60"]}]
    page.get_by_role("button", name="Show removed chapters").click()
    sheet = page.get_by_role("dialog", name="Removed chapters")
    expect(sheet.get_by_role("button", name="Put back")).to_be_disabled()
    sheet.get_by_role("checkbox").first.check()
    sheet.get_by_role("button", name="Put back 1 chapter").click()
    expect(page.locator(".skipped")).to_contain_text("1 chapter removed")
    assert server.removed == {90}


def test_suggestions_can_be_turned_down(page, site):
    server = _open(page, site, suggested=[30])
    page.get_by_role("button", name="Look at likely").click()
    page.get_by_role("button", name="Keep them all").click()
    expect(page.locator(".skipped")).to_have_count(0)
    assert server.writes("/removed") == [{"keep": ["s30"]}]


def test_playback_goes_past_a_removed_chapter(page, site):
    _open(page, site, position=0)
    page.get_by_role("button", name="Resume").click()
    expect(page.get_by_role("button", name="Pause")).to_be_visible()
    page.get_by_role("button", name="Chapters", exact=True).click()
    _menu(page, 1127, "Remove this chapter")
    expect(page.locator(".toast")).to_contain_text("Removed")
    page.get_by_role("button", name="Open player").or_(page.get_by_role("link", name="Open player")).first.click()
    expect(page.get_by_role("heading", name="Lantern 1126")).to_be_visible()
    page.get_by_role("button", name="Next chapter").click()
    expect(page.get_by_role("heading", name="Lantern 1128")).to_be_visible()
    page.get_by_role("button", name="Previous chapter").click()
    expect(page.get_by_role("heading", name="Lantern 1126")).to_be_visible()


def test_removing_the_one_that_plays_goes_on_with_the_next(page, site):
    _open(page, site, position=0)
    page.get_by_role("button", name="Resume").click()
    expect(page.get_by_role("button", name="Pause")).to_be_visible()
    page.get_by_role("button", name="Chapters", exact=True).click()
    _menu(page, 1126, "Remove this chapter")
    expect(page.locator(".chapter.now")).to_contain_text("Lantern 1127")
    assert page.evaluate("import('/js/player/player.js').then(({player}) => player.playing && player.section.id === 's1127' && player.index === 1125)")


def test_a_place_in_a_removed_chapter_resumes_after_it(page, site):
    _open(page, site, removed=[1126], position=848)
    expect(_chapter(page, 1127)).to_be_in_viewport()
    page.get_by_role("button", name="Resume").click()
    expect(page.get_by_role("heading", name="Lantern 1127")).to_be_visible()
    page.wait_for_timeout(300)
    assert int(page.get_by_role("slider", name="Position in chapter").input_value()) < 60


def test_a_place_in_a_removed_last_chapter_waits_for_the_next_one(page, site):
    _open(page, site, removed=[TOTAL], at=TOTAL)
    page.get_by_role("button", name="Resume").click()
    expect(page.locator(".toast")).to_contain_text("isn’t ready")


def test_on_the_real_server(page, site, book):  # noqa: F811
    work, _ = book
    expect(page.locator(".skipped")).to_have_count(1)                  # the skipped ones
    _row(page, 42).get_by_role("button", name="More for").click()
    page.get_by_role("button", name="Remove this chapter").click()
    expect(page.locator(".skipped").nth(1)).to_contain_text("1 chapter removed")
    expect(_row(page, 42)).to_have_count(0)
    page.reload()
    expect(_row(page, 41)).to_be_in_viewport()
    expect(_row(page, 42)).to_have_count(0)
    expect(_row(page, 43)).to_be_in_viewport()
    page.get_by_role("button", name="Show removed chapters").click()
    page.get_by_role("checkbox").check()
    page.get_by_role("button", name="Put back 1 chapter").click()
    expect(_row(page, 42)).to_have_count(1)
