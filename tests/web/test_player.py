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


def test_driving_on_its_side_keeps_clear_of_the_edges(page, site):
    page.set_viewport_size({"width": 844, "height": 390})
    Server(page)
    page.goto(f"{site}/#/driving")
    play = page.get_by_role("button", name="Play").bounding_box()
    ahead = page.get_by_role("button", name="Forward 15 seconds").bounding_box()
    assert play["x"] >= 14 and ahead["x"] + ahead["width"] <= 844 - 14 and play["y"] + play["height"] <= 390 - 14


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


PLAYER = "import('/js/player/player.js').then(({ player }) => %s)"


def _open_other(page):
    """Another book is opened, whose first chapter is ready."""
    page.evaluate(PLAYER % """{ const s = { ...player.section ?? {}, id: 'other', ordinal: 1, number: 1, title: 'Other', title_translated: 'Other',
      status: 'audio_ready', render: { duration_s: 60, audio_url: '/silence/60.wav' } };
      player.open({ work_id: 'other', title: 'Other book' }, { total: 1, load: async () => undefined }, 0, s); }""")


def _now(page):
    return page.evaluate(PLAYER % "[player.book.work_id, player.section.id]")


def test_a_late_previous_chapter_does_not_land_in_another_book(page, site):
    server = _resume(page, site, at=1101)                   # the one before is on a page not fetched yet
    server.hold = "offset=1000"
    page.get_by_role("button", name="Previous chapter").click()
    page.wait_for_timeout(200)
    assert server.held
    _open_other(page)
    server.release()
    page.wait_for_timeout(300)
    assert _now(page) == ["other", "other"]
    assert not [b for m, p, b in server.sent if p == "/api/v2/library/other/progress" and b["section_id"] != "other"]


def test_a_loading_screen_that_was_left_does_not_take_over_the_player(page, site):
    server = Server(page)
    server.hold = "/sections/s1126"
    page.goto(f"{site}/#/player")
    page.wait_for_timeout(300)
    assert server.held
    page.evaluate("location.hash = '#/you'")
    _open_other(page)
    server.release()
    page.wait_for_timeout(300)
    assert _now(page) == ["other", "other"]


def test_the_sleep_timer_saves_the_next_chapter_as_the_place(page, site):
    server = _resume(page, site, position=0, audio_s=4)
    page.get_by_role("button", name="Sleep timer").click()
    page.get_by_role("button", name="1 chapter").click()
    expect(page.get_by_role("heading", name="Lantern 1127")).to_be_visible()
    page.wait_for_timeout(300)
    last = server.writes("/progress")[-1]
    assert (last["section_id"], last["position_s"]) == ("s1127", 0)


def test_a_place_that_could_not_be_saved_is_said_and_sent_again(page, site):
    server = _resume(page, site)
    page.wait_for_function("+document.querySelector('.player input[type=range]').value >= 849")
    page.route("**/progress", lambda r: r.abort())
    page.get_by_role("button", name="Pause").click()
    expect(page.locator(".toast")).to_contain_text("Your place couldn’t be saved")
    page.unroute("**/progress")
    before = len(server.writes("/progress"))
    page.wait_for_timeout(11_500)
    again = server.writes("/progress")[before:]
    assert len(again) == 1 and again[0]["position_s"] > 848


def test_looking_ahead_asks_once_while_the_answer_is_on_its_way(page, site):
    server = _resume(page, site, at=1129, position=100)     # the next two aren't ready
    page.wait_for_timeout(300)
    server.hold = "/sections[?]"
    _slider(page).fill("1500")                              # past 80%
    page.wait_for_timeout(1500)
    assert len(server.held) == 1


def test_playing_does_not_depend_on_which_chapters_the_list_shows(page, site):
    """In a list without the skipped chapters, places change when some of them are fetched."""
    server = Server(page, at=None)
    server.hidden, server.work = 10, {"skipped": {"count": 10, "hidden": True}, "start": 11}
    page.goto(f"{site}/#/book/say")
    row = page.locator(".chapter", has_text="Lantern 15")
    expect(page.locator(".chapter").first).to_contain_text("Lantern 11")
    with page.expect_request(lambda r: "/sections?" in r.url and "skipped=false" not in r.url):
        row.get_by_role("button", name="Lantern 15").first.click()
    expect(page.get_by_role("heading", name="Lantern 15")).to_be_visible()
    server.hidden = 5
    for n in (16, 17):
        page.get_by_role("button", name="Next chapter").click()
        expect(page.get_by_role("heading", name=f"Lantern {n}")).to_be_visible()
