"""Several voices for one book, against the real server and a worker with a made-up voice."""

import re

import httpx
import pytest

from tests.characterization.fixture_data import USER_A, USER_B
from tests.compat.test_voice_choice import TwoSpeeds
from tests.compat.test_worker_end_to_end import _worker
from tests.unit.documents.made_up_books import epub

sync_api = pytest.importorskip("playwright.sync_api")
expect = sync_api.expect
ME, OTHER = ({"Tailscale-User-Login": u} for u in (USER_A, USER_B))


def _pages(copy):
    """Three chapters. `copy` makes it another book each time: the same file twice is one book."""
    return {f"{n}.xhtml": f"<h1>Chapter {n}</h1>" + "".join(
        f"<p>Lantern number {i} of evening {n} was lit, and carrier {copy} took it a little further along the lane.</p>"
        for i in range(12)) for n in (1, 2, 3)}


@pytest.fixture
def book(site):
    """Three chapters, shared, narrated in Bella; whoever looks has Michael as their voice."""
    client = httpx.Client(base_url=str(site), headers=ME)
    client.put("/api/settings/voices/select", json={"voice": "af_bella"})
    book.n = getattr(book, "n", 0) + 1
    id = client.post("/api/v2/uploads", params={"name": "lanterns.epub", "share": True}, content=epub(_pages(book.n))).json()["work_id"]
    client.put("/api/queue/reorder", json={"novel_ids": [id]})
    _narrate(site, id)
    client.put("/api/settings/voices/select", json={"voice": "am_michael"})
    return id


def _narrate(site, id, times=10):
    client = httpx.Client(base_url=str(site), headers=ME, timeout=20)
    w, _ = _worker(client, site.data, {"used": 0}, tts_cls=TwoSpeeds)
    for _ in range(times):
        with site.deps.store.reading() as s:
            if not s.queue.narrations_waiting(id):
                return
        w.render_once()


def _sheet(page, site, id):
    page.goto(f"{site}/#/book/{id}")
    page.get_by_role("button", name="More for this book").click()
    page.locator(".sheet").get_by_role("button", name="Voice", exact=True).click()
    sheet = page.get_by_role("dialog", name="Voice for this book")
    expect(sheet.get_by_role("radio", name="Bella")).to_be_checked()
    return sheet


def _ask(sheet):
    sheet.get_by_role("button", name="Narrate it in Michael, your voice").click()
    expect(sheet).to_contain_text(re.compile(r"Michael would narrate 3 chapters, about \d+ min of audio"))
    sheet.get_by_role("button", name="Narrate", exact=True).click()
    expect(sheet).to_contain_text("0 of 3 chapters ready, the rest are waiting")


def test_asking_for_another_voice_warns_first_and_changes_nothing_yet(page, site, book):
    sheet = _sheet(page, site, book)
    expect(sheet).to_contain_text("3 chapters ready")
    sheet.get_by_role("button", name="Narrate it in Michael, your voice").click()
    sheet.get_by_role("button", name="Not now").click()
    expect(sheet.get_by_role("radio")).to_have_count(1)
    _ask(sheet)
    expect(sheet.get_by_role("radio", name="Bella")).to_be_checked()
    sheet.get_by_role("button", name="Close").click()
    expect(page.locator(".chapter.waiting")).to_have_count(0)
    expect(page.locator(".chapter")).to_have_count(3)


def test_a_version_can_be_stopped_again(page, site, book):
    sheet = _sheet(page, site, book)
    _ask(sheet)
    sheet.get_by_role("button", name="Stop narrating in Michael").click()
    expect(sheet.get_by_role("radio")).to_have_count(1)


def test_chapters_the_voice_does_not_have_yet_are_marked(page, site, book):
    sheet = _sheet(page, site, book)
    _ask(sheet)
    _narrate(site, book, 1)
    sheet.get_by_role("radio", name="Michael").check()
    expect(sheet).to_contain_text("1 of 3 chapters ready, the rest are waiting")
    sheet.get_by_role("button", name="Close").click()
    expect(page.locator(".chapter.waiting")).to_have_count(2)
    other = httpx.get(f"{site}/api/v2/works/{book}", headers=OTHER).json()
    assert other["status_counts"] == {"audio_ready": 3}


def test_switching_while_listening_goes_on_at_the_same_sentence(page, site, book):
    sheet = _sheet(page, site, book)
    _ask(sheet)
    _narrate(site, book)
    sheet.get_by_role("button", name="Close").click()
    page.evaluate("import('/js/player/player.js').then((m) => { window.p = m.player; })")
    page.locator(".chapter .open").first.click()
    page.wait_for_function("window.p?.playing && window.p.position > 0")
    page.evaluate("p.setSpeed(0.5); p.seek(6)")
    page.wait_for_function("p.position >= 6 && p.position < 8")
    long = page.evaluate("p.duration")
    page.goto(f"{site}/#/book/{book}")
    page.get_by_role("button", name="More for this book").click()
    page.locator(".sheet").get_by_role("button", name="Voice", exact=True).click()
    page.get_by_role("radio", name="Michael").check()
    expect(page.locator(".toast")).to_contain_text("You hear Michael in this book now")
    page.wait_for_function(f"p.playing && p.duration > {long} + 5")
    at = page.evaluate("p.position")
    assert 9 < at < 17, at          # Michael takes nearly twice as long
    assert page.evaluate("p.speed") == 0.5
    page.evaluate("p.pause()")


def test_a_chapter_the_new_voice_does_not_have_closes_the_player(page, site, book):
    sheet = _sheet(page, site, book)
    _ask(sheet)
    sheet.get_by_role("button", name="Close").click()
    page.evaluate("import('/js/player/player.js').then((m) => { window.p = m.player; })")
    page.locator(".chapter .open").first.click()
    page.wait_for_function("window.p?.playing && window.p.position > 0")
    page.goto(f"{site}/#/book/{book}")
    page.get_by_role("button", name="More for this book").click()
    page.locator(".sheet").get_by_role("button", name="Voice", exact=True).click()
    page.get_by_role("radio", name="Michael").check()
    expect(page.locator(".toast")).to_contain_text("Michael hasn’t narrated your chapter yet")
    assert page.evaluate("p.section") is None


def test_an_added_voice_says_what_it_is_made_of_and_an_older_version_of_it_is_told_apart(page, site, book):
    from readaloud.base.models import VoicePreset, VoiceWeight
    from readaloud.core.voice_previews import added_preview_key
    client = httpx.Client(base_url=str(site), headers=ME)

    def add(blend):
        p = VoicePreset("dusk", "kokoro", (VoiceWeight("am_michael", 1 - blend), VoiceWeight("ff_siwis", blend)), pronunciation="en-us")
        clip = site.data / added_preview_key("kokoro", p.hash)
        clip.parent.mkdir(parents=True, exist_ok=True)
        clip.write_bytes(b"mp3")
        assert client.post("/internal/v1/voices", json={"id": "dusk", "name": "Dusk", "preset": p.to_dict()}).json()["accepted"]
    add(0.25)
    page.goto(f"{site}/#/you")
    page.locator("summary", has_text="Your own voices").click()
    row = page.locator(".voices li").first
    expect(row).to_contain_text("DuskMix of Michael and Siwis (French)")
    row.get_by_role("radio").check()
    expect(page.locator(".toast")).to_contain_text("Dusk will read the books you add")
    page.goto("about:blank")             # the toast lies over the button that opens the menu
    sheet = _sheet(page, site, book)
    sheet.get_by_role("button", name="Narrate it in Dusk, your voice").click()
    sheet.get_by_role("button", name="Narrate", exact=True).click()
    expect(sheet.get_by_role("radio", name="Dusk")).to_be_visible()
    sheet.get_by_role("button", name="Close").click()
    add(0.5)
    page.goto("about:blank")
    sheet = _sheet(page, site, book)
    expect(sheet).to_contain_text("Dusk (earlier version)")
    expect(sheet.get_by_role("button", name="Narrate it in Dusk, your voice")).to_be_visible()
    client.put("/api/settings/voices/select", json={"voice": "af_bella"})
