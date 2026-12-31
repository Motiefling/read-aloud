"""Switching the server from the first app (pwa/) to the new one, on a phone that already used the first."""

import json
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from readaloud.apps.server.compat_app import PROJECT_ROOT, create_app
from readaloud.base.config.server import ServerSettings
from tests.compat.test_worker_end_to_end import _server

from .conftest import LOGIN, WEB
from .made_up import Server, until

sync_api = pytest.importorskip("playwright.sync_api")
expect = sync_api.expect
OLD = PROJECT_ROOT / "pwa"
WORKERS = "navigator.serviceWorker.getRegistrations().then((r) => r.length)"


def _files(root: Path):
    def answer(route):
        path = route.request.url.split("/", 3)[3].split("?")[0] or "index.html"
        file = root / path
        route.fulfill(path=file) if file.is_file() else route.fulfill(status=404)
    return answer


def test_the_old_apps_worker_and_copies_are_gone_and_the_new_app_shows(browser, site):
    """The old app is answered in place of the server's files until the switch."""
    context = browser.new_context(extra_http_headers=LOGIN, viewport={"width": 390, "height": 844})
    old = _files(OLD)
    context.route(lambda url: url.startswith(site) and "/api/" not in url and "/ws" not in url, old)
    page = context.new_page()
    page.goto(site)
    expect(page.get_by_role("heading", name="My Light Novels")).to_be_visible()
    page.evaluate("navigator.serviceWorker.ready.then(() => 1)")
    until(page, "caches.keys().then((k) => k.length === 1)")
    page.evaluate("caches.open('audiobook-cache-v22').then((c) => c.put('/api/novels/x/chapters/1/audio', new Response('x')))")
    page.close()

    context.unroute_all()                                     # the switch: the server gives web/ from here
    page = context.new_page()
    page.goto(site)
    expect(page.get_by_role("heading", name="Your shelf")).to_be_visible()
    until(page, f"{WORKERS}.then((n) => n === 0)")
    assert page.evaluate("caches.keys()") == []
    page.evaluate("fetch('/js/main.js?audio').then((r) => r.text())")
    page.wait_for_timeout(200)
    assert page.evaluate("caches.keys()") == [], "nothing is copied any more"
    page.close()                                              # the emptied worker leaves with the page
    page = context.new_page()
    page.goto(site)
    expect(page.get_by_role("heading", name="Your shelf")).to_be_visible()
    assert page.evaluate("navigator.serviceWorker.controller") is None
    context.close()


def test_which_app_is_served_is_a_setting(tmp_path):
    assert ServerSettings().frontend == "pwa", "nothing changes until someone sets it"
    with pytest.raises(ValueError):
        ServerSettings(frontend="/etc")
    deps, _ = _server(tmp_path)
    for name, title in (("pwa", "Light Novel Audiobooks"), ("web", "Read-aloud")):
        with TestClient(create_app(deps, run_startup_hook=False, run_acquire_pool=False, pwa_dir=PROJECT_ROOT / name)) as c:
            assert f"<title>{title}</title>" in c.get("/").text
            assert c.get("/sw.js").headers["cache-control"] == "no-cache"


def test_the_new_app_can_be_tried_beside_the_old_one(browser, tmp_path):
    deps, _ = _server(tmp_path)
    app = create_app(deps, run_startup_hook=False, run_acquire_pool=False, pwa_dir=OLD, preview_dir=WEB)
    with TestClient(app) as c, browser.new_context() as context:
        assert "<title>Light Novel Audiobooks</title>" in c.get("/").text
        assert c.get("/new").url.path == "/new/"

        def answer(route):
            url = route.request.url
            r = c.request(route.request.method, url.split("http://phone.test")[1], headers=LOGIN) if "phone.test" in url else None
            route.fulfill(status=r.status_code, headers=dict(r.headers), body=r.content) if r else route.abort()

        context.route("**", answer)
        page = context.new_page()
        for path, heading in (("new/", "Your shelf"), ("", "My Light Novels"), ("new/#/you", "You")):
            page.goto(f"http://phone.test/{path}")
            expect(page.get_by_role("heading", name=heading, exact=True)).to_be_visible()


def test_it_can_be_put_on_the_home_screen(page, site):
    Server(page)
    page.goto(site)
    manifest = json.loads((WEB / "manifest.json").read_text())
    for icon in manifest["icons"]:
        assert page.request.get(f"{site}/{icon['src']}").ok
    session = page.context.new_cdp_session(page)
    assert session.send("Page.getAppManifest")["errors"] == []
    old = json.loads((OLD / "manifest.json").read_text())
    assert manifest["start_url"] == manifest["id"] == old["start_url"], "the same app to a phone that has the old one"
