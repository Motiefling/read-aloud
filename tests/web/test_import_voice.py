"""Importing a voice in the app, with the real server and a worker with a made-up voice."""

import json

import httpx
import pytest

from tests.compat.test_added_voices import performer
from tests.compat.test_import_voice import file
from tests.compat.test_worker_end_to_end import _worker

from .test_voices import ME

sync_api = pytest.importorskip("playwright.sync_api")
expect = sync_api.expect


def _choose(page, name, content):
    page.get_by_label("Voice file").set_input_files({"name": name, "mimeType": "application/json", "buffer": content.encode()})


def _own(page):
    return page.locator(".languages details").filter(has=page.get_by_text("Your own voices", exact=True))


def _record(site):
    client = httpx.Client(base_url=str(site), headers=ME, timeout=20)
    w, _ = _worker(client, site.data, {"used": 0}, tts_cls=performer)
    w.long_poll_s = 0
    w.render_once()


def _import(page, content, name=None):
    page.get_by_role("button", name="Import voice").click()
    _choose(page, "evening_dusk.json", json.dumps(content))
    if name:
        page.get_by_label("Name", exact=True).fill(name)
    page.get_by_role("button", name="Import", exact=True).click()


def test_import_wait_for_the_sample_choose_replace_and_remove(page, site):
    page.goto(f"{site}/#/you")
    page.get_by_role("button", name="Import voice").click()
    go = page.get_by_role("button", name="Import", exact=True)
    expect(go).to_be_disabled()
    _choose(page, "holiday.json", '{"some": "thing"}')
    expect(page.get_by_role("alert")).to_contain_text("This isn’t a voice from the workbench")
    _choose(page, "evening_dusk.json", json.dumps(file()))
    expect(page.get_by_label("Name", exact=True)).to_have_value("Evening dusk")
    page.get_by_label("Name", exact=True).fill("Dusk")
    go.click()
    expect(page.locator(".toast")).to_contain_text("Dusk is imported")
    own = _own(page)
    expect(own).to_contain_text("Waiting for its sample: the worker on the PC isn’t running")
    expect(own.get_by_role("radio", name="Dusk")).to_be_disabled()
    _record(site)
    expect(own).to_contain_text("Mix of Michael and Siwis (French)", timeout=8000)
    own.get_by_role("radio", name="Dusk").check()
    expect(page.locator(".toast")).to_contain_text("Dusk will read the books you add")

    _import(page, file(blend=0.6), "dusk")
    expect(page.get_by_role("alert")).to_contain_text("There is already a voice called dusk")
    page.get_by_role("button", name="Replace it").click()
    expect(page.get_by_role("dialog")).to_have_count(0)
    expect(own.get_by_role("radio")).to_have_count(1)
    _record(site)
    expect(own.get_by_role("radio")).to_be_enabled(timeout=8000)

    def remove():
        own.get_by_role("button", name="More for").click()
        page.get_by_role("button", name="Remove this voice").click()
        page.get_by_role("button", name="Remove", exact=True).click()
    remove()
    expect(page.locator(".toast")).to_contain_text("chosen it as their voice")
    httpx.put(f"{site}/api/settings/voices/select", json={"voice": "af_bella"}, headers=ME)
    remove()
    expect(own).to_have_count(0)


def test_what_is_left_out_of_the_file_is_told(page, site):
    page.goto(f"{site}/#/you")
    _import(page, file(pronounce={"Xiao": "Shao"}), "Harbor")
    expect(page.get_by_role("dialog", name="Harbor is imported")).to_contain_text("add them as word fixes")
    page.get_by_role("button", name="OK").click()
    expect(_own(page).get_by_text("Harbor")).to_be_visible()
    httpx.delete(f"{site}/api/v2/voices/own-harbor", headers=ME)


def test_a_sample_that_could_not_be_recorded_says_so(page, site):
    page.route("**/api/settings/voices", lambda r: r.fulfill(json={"current_voice": "own-x", "voices": [
        {"id": "own-x", "name": "X", "full_name": "X", "language": None, "accent": "Added", "gender": "voice", "grade": "-",
         "about": "Made from Heart", "state": "failed", "problem": "out of memory"}]}))
    page.goto(f"{site}/#/you")
    expect(_own(page)).to_contain_text("Its sample couldn’t be recorded: out of memory. Import it again to try once more.")
