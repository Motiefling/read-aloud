"""Pictures come from addresses that a site's page names, so where they lead is checked."""

import asyncio
import socket

import httpx
import pytest

from readaloud.adapters.sources.download import download
from readaloud.core.ports.source import SourceError

HOSTS = {"img.example": "93.184.215.14", "cdn.example": "93.184.215.15", "home.example": "192.168.1.5",
         "tailnet.example": "100.101.102.103"}


@pytest.fixture(autouse=True)
def names(monkeypatch):
    real = socket.getaddrinfo
    monkeypatch.setattr(socket, "getaddrinfo", lambda host, *a, **k: real(HOSTS.get(host, host), *a, **k))


def get(url, answer, max_bytes=100, **kw):
    asked = []

    def handle(request):
        asked.append(request)
        return answer(request)

    async def run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
            return await download(client, url, max_bytes, **kw)
    try:
        return asyncio.run(run()), asked
    except SourceError as e:
        return e, asked


def test_follows_a_redirect_and_keeps_the_cookies_to_the_first_address():
    def answer(r):
        return httpx.Response(302, headers={"location": "https://cdn.example/b.jpg"}) if r.url.host == "img.example" \
            else httpx.Response(200, content=b"picture")
    got, asked = get("https://img.example/a.jpg", answer, cookies={"check": "passed"})
    assert got == b"picture"
    assert [r.headers.get("cookie") for r in asked] == ["check=passed", None]


@pytest.mark.parametrize("url", ["http://127.0.0.1/x", "http://[::1]/x", "http://[::ffff:127.0.0.1]/x", "http://home.example/x",
                                 "http://tailnet.example:8000/x", "http://169.254.169.254/x", "file:///etc/hosts"])
def test_never_asks_an_address_that_is_not_public(url):
    got, asked = get(url, lambda r: httpx.Response(200, content=b"picture"))
    assert isinstance(got, SourceError) and not asked
    got, asked = get("https://img.example/a.jpg", lambda r: httpx.Response(302, headers={"location": url}))
    assert isinstance(got, SourceError) and [r.url.host for r in asked] == ["img.example"]


def test_stops_at_the_size_limit_without_being_told_the_size():
    sent = []

    async def endless():
        while True:
            sent.append(1)
            yield b"0" * 40
    got, _ = get("https://img.example/a.jpg", lambda r: httpx.Response(200, content=endless()))
    assert "larger" in str(got) and len(sent) == 3


def test_gives_up_on_a_redirect_loop():
    got, asked = get("https://img.example/a", lambda r: httpx.Response(302, headers={"location": "/a"}))
    assert "redirects" in str(got) and len(asked) == 6
