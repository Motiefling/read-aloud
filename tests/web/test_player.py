"""The player: real playback of silence, the controls, saving, the sleep timer, driving and the water lock."""

import pytest

from .made_up import Server, number

sync_api = pytest.importorskip("playwright.sync_api")
expect = sync_api.expect


def _resume(page, site, **kw):
    server = Server(page, **kw)
    page.goto(site)
    page.get_by_role("button", name="Resume").click()
    expect(page.get_by_role("button", name="Pause")).to_be_visible()
    return server


def _slider(page):
    return page.get_by_role("slider", name="Position in chapter")


def _at(page):
    return int(_slider(page).input_value())


def test_resume_plays_from_the_bookmark_at_the_saved_speed(page, site):
    server = _resume(page, site)
    expect(page.get_by_role("heading", name="Lantern 1126")).to_be_visible()
    page.wait_for_function("+document.querySelector('.player input[type=range]').value >= 849")
    assert 849 <= _at(page) < 870
    expect(page.locator(".times")).to_contain_text("7 min left")
    page.wait_for_timeout(300)
    saved = server.writes("/progress")[-1]
    assert saved["section_id"] == "s1126" and saved["position_s"] >= 848 and saved["speed"] == 2


def test_skips_are_15_seconds_and_the_slider_seeks(page, site):
    _resume(page, site)
    page.get_by_role("button", name="Pause").click()
    before = _at(page)
    page.get_by_role("button", name="Back 15 seconds").click()
    page.wait_for_function(f"+document.querySelector('.player input[type=range]').value <= {before - 14}")
    assert before - 16 <= _at(page) <= before - 14
    page.get_by_role("button", name="Forward 15 seconds").click()
    page.wait_for_function(f"+document.querySelector('.player input[type=range]').value >= {before - 1}")
    _slider(page).fill("100")
    page.wait_for_function("+document.querySelector('.player input[type=range]').value === 100")


def test_next_skips_chapters_that_are_not_ready(page, site):
    _resume(page, site, at=1129)
    page.get_by_role("button", name="Next chapter").click()
    expect(page.get_by_role("heading", name="Lantern 1132")).to_be_visible()    # 1130 failed, 1131 is waiting
    page.get_by_role("button", name="Previous chapter").click()
    expect(page.get_by_role("heading", name="Lantern 1129")).to_be_visible()


def test_a_chapter_that_ends_is_read_and_the_next_one_plays(page, site):
    server = _resume(page, site, position=0, audio_s=2, speed=2.0)
    expect(page.get_by_role("heading", name="Lantern 1127")).to_be_visible()
    expect(page.get_by_role("button", name="Pause")).to_be_visible()
    assert any(m == "PUT" and p.endswith(f"/listened/say/{number(1126)}") for m, p, _ in server.sent)
    page.wait_for_timeout(300)
    assert server.writes("/progress")[-1]["section_id"] != "s1126"


def test_the_sleep_timer_stops_at_the_end_of_the_chapter(page, site):
    _resume(page, site, position=0, audio_s=6)
    page.get_by_role("button", name="Sleep timer").click()
    page.get_by_role("button", name="1 chapter").click()
    expect(page.locator(".tools")).to_contain_text("1 chapter")
    expect(page.locator(".toast")).to_contain_text("The sleep timer stopped playback")
    expect(page.get_by_role("heading", name="Lantern 1127")).to_be_visible()
    expect(page.get_by_role("button", name="Play", exact=True)).to_be_visible()


def test_speed_is_kept_for_the_book_and_as_the_usual_one(page, site):
    server = _resume(page, site)
    page.get_by_role("button", name="2x").click()
    page.get_by_role("button", name="Faster").click()
    expect(page.locator(".speed-now")).to_have_text("2.1x")
    page.wait_for_timeout(700)
    assert server.writes("/progress")[-1]["speed"] == 2.1
    assert server.writes("/settings/playback_speed") == [{"value": 2.1}]


def test_opening_the_player_does_not_move_the_bookmark(page, site):
    server = Server(page)
    page.goto(f"{site}/#/player")
    expect(page.get_by_role("button", name="Play", exact=True)).to_be_visible()
    page.wait_for_function("+document.querySelector('.player input[type=range]').value === 848")
    page.goto("about:blank")
    assert server.writes("/progress") == []


def test_driving_has_three_big_buttons_and_leads_back(page, site):
    _resume(page, site)
    page.get_by_role("link", name="Driving").click()
    expect(page.get_by_role("button", name="Exit")).to_be_visible()
    for name, least in (("Pause", 300), ("Back 15 seconds", 150), ("Forward 15 seconds", 150)):
        box = page.get_by_role("button", name=name).bounding_box()
        assert min(box["width"], box["height"]) >= least, name
    page.get_by_role("button", name="Pause").click()
    page.get_by_role("button", name="Play").click()
    page.get_by_role("button", name="Exit").click()
    expect(page.get_by_role("heading", name="Lantern 1126")).to_be_visible()


def test_the_water_lock_opens_only_with_a_full_slide(page, site):
    _resume(page, site)
    page.get_by_role("button", name="Lock").click()
    lock = page.get_by_role("dialog", name="Water lock")
    expect(lock).to_be_visible()
    track, knob = page.locator(".track").bounding_box(), page.locator(".knob").bounding_box()
    y = knob["y"] + 28
    page.mouse.click(track["x"] + track["width"] - 20, y)       # a drop at the far end
    page.keyboard.press("Escape")
    page.go_back()

    def slide(share):
        page.mouse.move(knob["x"] + 28, y)
        page.mouse.down()
        page.mouse.move(knob["x"] + 28 + (track["width"] - 72) * share, y, steps=5)
        page.mouse.up()

    slide(0.6)
    expect(lock).to_be_visible()
    slide(1)
    expect(lock).to_have_count(0)
    expect(page.get_by_role("heading", name="Lantern 1126")).to_be_visible()


def test_missing_audio_says_so_and_can_be_retried(page, site):
    Server(page)
    page.route("**/silence/**", lambda r: r.fulfill(status=404, body="{}"))
    page.goto(site)
    page.get_by_role("button", name="Resume").click()
    expect(page.get_by_role("alert")).to_contain_text("This chapter’s audio is missing")
    expect(page.get_by_role("button", name="Play", exact=True)).to_be_visible()
    page.unroute("**/silence/**")
    page.get_by_role("button", name="Try again").click()
    expect(page.get_by_role("button", name="Pause")).to_be_visible()
    expect(page.get_by_role("button", name="Open chapters")).to_be_visible()


def test_the_small_player_follows_to_other_screens(page, site):
    _resume(page, site)
    page.get_by_role("button", name="Chapters", exact=True).click()
    mini = page.get_by_role("complementary", name="Player")
    expect(mini).to_contain_text("Lantern 1126")
    mini.get_by_role("button", name="Pause").click()
    page.locator(".chapter", has_text="Lantern 1128").locator(".open").click()
    expect(page.get_by_role("heading", name="Lantern 1128")).to_be_visible()
    page.get_by_role("button", name="Close player").click()
    expect(page.locator(".chapter.now")).to_contain_text("Lantern 1128")


def test_the_place_survives_a_seek_that_the_browser_drops(page, site):
    """Chromium sometimes lands at 0 when asked to seek right after loading; here it always does, once."""
    page.add_init_script("""const real = window.Audio; window.Audio = function (...a) { const audio = new real(...a); let dropped = false;
      audio.addEventListener('seeking', () => { if (!dropped) { dropped = true; audio.currentTime = 0; } }); return audio; }""")
    server = _resume(page, site)
    page.wait_for_function("+document.querySelector('.player input[type=range]').value >= 849")
    page.wait_for_timeout(500)
    assert all(body["position_s"] >= 848 for body in server.writes("/progress"))
