"""Correcting a chapter in read along, against the real server: saved, narrated again, and played on in the new audio."""

import pytest
from fastapi.testclient import TestClient

from tests.compat.test_worker_end_to_end import _worker
from tests.unit.documents.made_up_books import novel

from .conftest import LOGIN

sync_api = pytest.importorskip("playwright.sync_api")
expect = sync_api.expect


@pytest.fixture
def chapter(page, site, site_app):
    client = TestClient(site_app, headers=LOGIN)
    client.deps, client.data = site_app.state.deps, site_app.state.deps.files.root
    work = client.post("/api/v2/uploads", params={"name": "lantern.epub"}, content=novel()).json()["work_id"]
    if client.get(f"/api/v2/works/{work}").json()["status_counts"].get("audio_ready") != 3:
        _finish(client)
    section = client.get(f"/api/v2/works/{work}/sections").json()["sections"][0]["id"]
    client.put(f"/api/v2/library/{work}/progress", json={"section_id": section, "position_s": 0})
    page.goto(f"{site}/#/read")
    expect(page.locator("article")).to_contain_text("a quiet evening")
    yield client, section
    changed = [p for p in client.get(f"/api/v2/sections/{section}/paragraphs").json()["paragraphs"] if p["original"] is not None]
    if changed:
        client.put(f"/api/v2/sections/{section}/paragraphs", json={"changes": [
            {"block_id": p["block_id"], "was": p["text"], "text": p["original"]} for p in changed]})
        _finish(client)


def _finish(client):
    w, _ = _worker(client, client.data, {"used": 0})
    while w.render_once() == "worked":
        pass


def _paragraph(page, words):
    return page.get_by_role("textbox").filter(has_text=words)


def test_correct_save_and_hear_the_new_audio(page, chapter):
    client, section = chapter
    page.get_by_role("button", name="Correct the text").click()
    save = page.get_by_role("button", name="Save and narrate again")
    expect(save).to_be_disabled()
    _paragraph(page, "a quiet evening").fill("It was a loud evening.")
    page.wait_for_timeout(1100)              # the time a narration was made is in whole seconds
    save.click()
    article = page.locator("article")
    expect(article).to_contain_text("you hear the old one")
    expect(article).to_contain_text("It was a loud evening.")
    expect(page.get_by_role("textbox")).to_have_count(0)
    before = page.evaluate("import('/js/player/player.js').then((m) => m.player.section.render.seekable_url)")
    _finish(client)
    expect(article).not_to_contain_text("you hear the old one", timeout=15_000)
    expect(page.locator("article .timed").first).to_be_visible()
    assert page.evaluate("import('/js/player/player.js').then((m) => m.player.section.render.seekable_url)") != before


def test_put_back_leave_out_and_cancel(page, chapter):
    page.get_by_role("button", name="Correct the text").click()
    words = _paragraph(page, "a quiet evening")
    box = page.get_by_label(words.get_attribute("aria-label"), exact=True)
    first = box.inner_text()
    box.fill("")
    back = page.get_by_role("button", name="Put back the original")
    expect(back).to_have_count(1)
    back.click()
    expect(box).to_have_text(first)
    expect(page.get_by_role("button", name="Save and narrate again")).to_be_disabled()
    box.fill("Something else.")
    page.get_by_role("button", name="Cancel").click()
    expect(page.locator("article")).to_contain_text("a quiet evening")
    page.get_by_role("button", name="Undo").click()
    expect(box).to_have_text("Something else.")
    page.get_by_role("button", name="Close read along").click()          # by accident
    page.evaluate("location.hash = '#/read'")
    page.get_by_role("button", name="Correct the text").click()
    expect(box).to_have_text("Something else.")
    page.get_by_role("button", name="Cancel").click()


def test_typing_is_not_a_shortcut_and_a_paragraph_stays_one(page, chapter):
    page.get_by_role("button", name="Correct the text").click()
    box = page.get_by_role("textbox").nth(1)
    box.focus()
    page.keyboard.press("End")
    page.keyboard.press("Enter")
    page.keyboard.type(" [ok]")
    expect(box).to_contain_text("[ok]")
    assert "\n" not in box.evaluate("(e) => e.textContent")
    assert page.evaluate("import('/js/player/player.js').then((m) => [m.player.playing, m.player.position])") == [False, 0]


def test_what_the_server_refuses_is_said_and_nothing_is_lost(page, chapter):
    page.route("**/paragraphs", lambda r: r.fulfill(status=409, json={"detail": "Somebody else changed this text."})
               if r.request.method == "PUT" else r.fallback())
    page.get_by_role("button", name="Correct the text").click()
    box = page.get_by_role("textbox").nth(1)
    box.fill("Mine.")
    page.get_by_role("button", name="Save and narrate again").click()
    expect(page.get_by_role("status")).to_contain_text("Somebody else changed this text.")
    expect(box).to_have_text("Mine.")
    expect(page.get_by_role("button", name="Save and narrate again")).to_be_enabled()
