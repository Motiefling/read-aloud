"""The redesigned frontend (web/) in a real browser, served by the real server on the migrated
characterization fixture. Skipped when Playwright or its Chromium isn't installed."""

import socket
import threading
import time
from pathlib import Path

import pytest
import uvicorn
from fastapi.responses import FileResponse
from fastapi.routing import APIRoute

from readaloud.apps.server.compat_app import create_app
from tests.characterization.fixture_data import USER_A
from tests.compat.test_worker_end_to_end import _server

from .made_up import silence

sync_api = pytest.importorskip("playwright.sync_api")
WEB = Path(__file__).resolve().parents[2] / "web"
LOGIN = {"Tailscale-User-Login": USER_A}


class Site(str):
    """The server's address, with what a test needs to work on its data directly."""
    deps = data = None


@pytest.fixture(scope="module")
def served(tmp_path_factory):
    """(address, the app behind it)"""
    tmp = tmp_path_factory.mktemp("web")
    deps, data = _server(tmp)
    deps.sites, deps.site_aliases = ["funs.me", "dxmwx.org"], {"fun8.us": "funs.me"}
    deps.acquire_source = lambda url: None      # new books are asked for, but nothing goes to a website
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    app = create_app(deps, run_startup_hook=False, pwa_dir=WEB, run_acquire_pool=False)

    def silent(seconds: int):
        path = tmp / f"{seconds}.wav"
        if not path.exists():
            path.write_bytes(silence(seconds))
        return FileResponse(path, media_type="audio/wav")

    app.router.routes.insert(0, APIRoute("/silence/{seconds}.wav", silent))
    server = uvicorn.Server(uvicorn.Config(
        app,
        host="127.0.0.1", port=port, log_level="warning"))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    deadline = time.monotonic() + 20
    while not server.started:
        assert thread.is_alive() and time.monotonic() < deadline, "the test server did not start"
        time.sleep(0.05)
    address = Site(f"http://127.0.0.1:{port}")
    address.deps, address.data = deps, data
    yield address, app
    server.should_exit = True
    thread.join(10)


@pytest.fixture(scope="module")
def site(served):
    return served[0]


@pytest.fixture(scope="module")
def site_app(served):
    return served[1]


@pytest.fixture(scope="module")
def browser():
    with sync_api.sync_playwright() as pw:
        try:
            b = pw.chromium.launch()
        except sync_api.Error as e:
            pytest.skip(f"no Chromium for Playwright: {str(e).splitlines()[0]}")
        yield b
        b.close()


@pytest.fixture
def page(browser):
    """A phone-sized page. Fails the test if a script on it throws."""
    context = browser.new_context(viewport={"width": 390, "height": 844}, extra_http_headers=LOGIN)
    p = context.new_page()
    p.set_default_timeout(5000)
    errors = []
    p.on("pageerror", lambda e: errors.append(str(e)))
    yield p
    context.close()
    assert not errors, errors
