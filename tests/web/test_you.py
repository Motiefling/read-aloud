"""You: the look, the speed for new books, gaming mode, and the voice with its samples."""

import pytest

from .made_up import Server, silence

sync_api = pytest.importorskip("playwright.sync_api")
expect = sync_api.expect


def _open(page, site, *open_too):
    server = Server(page)
    page.route("**/preview", lambda r: r.fulfill(body=silence(5), content_type="audio/wav"))
    page.goto(f"{site}/#/you")
    expect(page.get_by_role("heading", name="Voice")).to_be_visible()
    for language in open_too:
        _section(page, language).locator("summary").click()
    return server


def _section(page, language):
    return page.locator(".languages details").filter(has=page.get_by_text(language, exact=True))


def test_the_look_is_kept_on_this_device(page, site):
    _open(page, site)
    page.get_by_role("button", name="Dark").click()
    expect(page.get_by_role("button", name="Dark")).to_be_focused()
    page.reload()
    expect(page.locator("html")).to_have_attribute("data-theme", "dark")
    expect(page.get_by_role("button", name="Dark")).to_have_attribute("aria-pressed", "true")
    page.get_by_role("button", name="Same as this device").click()
    expect(page.locator("html")).to_have_attribute("data-theme", "light")


def test_the_speed_for_new_books_is_saved_once(page, site):
    server = _open(page, site)
    for _ in range(3):
        page.get_by_role("button", name="Slower").click()
    expect(page.locator(".speed-now")).to_have_text("1.7x")
    page.wait_for_timeout(700)
    assert server.writes("playback_speed") == [{"value": 1.7}]


def test_gaming_mode_on_the_real_server(page, site):
    def setting():
        return page.request.get(f"{site}/api/worker").json()["gaming"]

    page.goto(f"{site}/#/you")
    page.get_by_role("button", name="On", exact=True).click()
    expect(page.get_by_text("paused until you turn this off")).to_be_visible()
    assert setting() == "on"
    page.reload()
    expect(page.get_by_role("button", name="On", exact=True)).to_have_attribute("aria-pressed", "true")
    page.get_by_role("button", name="Automatic").click()
    expect(page.get_by_role("button", name="Automatic")).to_have_attribute("aria-pressed", "true")
    assert setting() == "auto"


def test_choosing_a_voice_can_be_undone(page, site):
    server = _open(page, site, "British English")
    george, bella = page.get_by_role("radio", name="George"), page.get_by_role("radio", name="Bella")
    expect(bella).to_be_checked()
    george.check()
    expect(page.locator(".toast")).to_contain_text("George will read the books you add")
    page.get_by_role("button", name="Undo").click()
    expect(bella).to_be_checked()
    assert server.writes("voices/select") == [{"voice": "bm_george"}, {"voice": "af_bella"}]


def test_a_voice_that_could_not_be_chosen_is_not_shown_as_chosen(page, site):
    _open(page, site, "British English")
    page.route("**/voices/select", lambda r: r.fulfill(status=503))
    page.get_by_role("radio", name="George").click()
    expect(page.locator(".toast")).to_contain_text("Can’t reach the server")
    expect(page.get_by_role("radio", name="Bella")).to_be_checked()


def test_quick_choices_are_sent_one_after_the_other(page, site):
    _open(page, site, "British English")
    held = []
    page.route("**/worker/gaming", lambda r: held.append(r))
    page.route("**/voices/select", lambda r: held.append(r))

    def answer(first, second):
        page.wait_for_timeout(150)
        assert len(held) == 1, "the second waits for the first"
        assert held[0].request.post_data_json.items() >= first.items()
        held.pop().fulfill(json={})
        page.wait_for_timeout(150)
        assert held[0].request.post_data_json.items() >= second.items()
        held.pop().fulfill(json={})

    page.get_by_role("button", name="On", exact=True).click()
    page.get_by_role("button", name="Off", exact=True).click()
    answer({"gaming": "on"}, {"gaming": "off"})
    expect(page.get_by_role("button", name="Off", exact=True)).to_have_attribute("aria-pressed", "true")
    page.get_by_role("radio", name="George").click()
    page.get_by_role("radio", name="Bella").click()
    answer({"voice": "bm_george"}, {"voice": "af_bella"})
    expect(page.locator(".toast")).to_contain_text("Bella will read")
    expect(page.get_by_role("radio", name="Bella")).to_be_checked()


def test_the_speed_follows_the_player_beside_it(page, site):
    page.set_viewport_size({"width": 1440, "height": 900})
    _open(page, site)
    expect(page.locator(".you .speed-now")).to_have_text("2x")
    page.evaluate("import('/js/player/player.js').then((m) => m.player.setSpeed(1.5))")
    expect(page.locator(".you .speed-now")).to_have_text("1.5x")


def test_one_sample_at_a_time(page, site):
    _open(page, site, "British English")
    page.get_by_role("button", name="Hear Bella").click()
    expect(page.get_by_role("button", name="Stop Bella")).to_be_visible()
    page.get_by_role("button", name="Hear George").click()
    expect(page.get_by_role("button", name="Stop George")).to_be_visible()
    expect(page.get_by_role("button", name="Hear Bella")).to_be_visible()
    page.get_by_role("button", name="Stop George").click()
    expect(page.get_by_role("button", name="Hear George")).to_be_visible()
    page.route("**/preview", lambda r: r.fulfill(status=404, json={}))
    page.get_by_role("button", name="Hear George").click()
    expect(page.locator(".toast")).to_contain_text("George’s sample didn’t load")


def test_voices_are_grouped_by_language_with_yours_open(page, site):
    _open(page, site)
    sections = page.locator(".languages details")
    assert sections.locator("summary .name").all_text_contents() == ["American English", "British English", "Brazilian Portuguese", "Spanish"]
    expect(page.locator(".languages details[open]")).to_have_count(1)
    expect(_section(page, "American English").locator("summary")).to_contain_text("1 voice, yours is Bella")
    spanish = _section(page, "Spanish")
    expect(spanish.get_by_role("radio")).to_have_count(0)
    spanish.locator("summary").click()
    assert spanish.get_by_role("heading").all_text_contents() == ["Women", "Men"]
    spanish.get_by_role("radio", name="Santa (Spanish)").check()
    expect(page.locator(".toast")).to_contain_text("Santa (Spanish) will read the books you add")
    expect(spanish.locator("summary")).to_contain_text("2 voices, yours is Santa")
    expect(_section(page, "American English").locator("summary")).not_to_contain_text("yours")
