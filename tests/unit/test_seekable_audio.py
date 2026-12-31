"""Byte ranges over a header and a stored file (apps/server/seekable_audio.py)."""

import pytest
from fastapi import FastAPI, Request
from fastapi.testclient import TestClient

from readaloud.apps.server.seekable_audio import SeekableFiles
from readaloud.core.ports.audio import SeekableFile

HEAD, STORED = b"HEADER", b"..sound of a lamp.."


class Fake:
    asked = 0

    def describe(self, path):
        self.asked += 1
        return SeekableFile(HEAD, 2, len(STORED) - 4, "audio/mp4") if path.suffix == ".mp3" else None


@pytest.fixture
def site(tmp_path):
    (tmp_path / "a.mp3").write_bytes(STORED)
    (tmp_path / "a.ogg").write_bytes(STORED)
    app, files = FastAPI(), SeekableFiles(Fake())

    @app.get("/{name}")
    def get(name: str, http: Request):
        return files.response(http, tmp_path / name)
    client = TestClient(app)
    client.fake, client.folder = files.audio, tmp_path
    return client


ALL = HEAD + STORED[2:-2]


@pytest.mark.parametrize("asked, status, answer", [
    (None, 200, ALL), ("bytes=0-", 206, ALL), ("bytes=0-0", 206, ALL[:1]), ("bytes=3-9", 206, ALL[3:10]), ("bytes=8-", 206, ALL[8:]),
    ("bytes=-4", 206, ALL[-4:]), ("bytes=5-9999", 206, ALL[5:]), ("bytes=9999-", 416, b""), ("bytes=0-1,4-5", 200, ALL), ("lines=1", 200, ALL)])
def test_ranges(site, asked, status, answer):
    r = site.get("/a.mp3", headers={"Range": asked} if asked else {})
    assert (r.status_code, r.content) == (status, answer)
    assert r.headers["accept-ranges"] == "bytes" and int(r.headers.get("content-length", 0)) == len(answer)
    if status == 206:
        first = ALL.index(answer) if asked != "bytes=0-0" else 0
        assert r.headers["content-range"] == f"bytes {first}-{first + len(answer) - 1}/{len(ALL)}"


def test_a_header_is_worked_out_once_until_the_file_changes(site):
    tag = [site.get("/a.mp3").headers["etag"] for _ in range(3)][0]
    assert site.fake.asked == 1
    (site.folder / "a.mp3").write_bytes(STORED + b"!")
    r = site.get("/a.mp3", headers={"Range": "bytes=0-1", "If-Range": tag})
    assert r.status_code == 200 and site.fake.asked == 2          # another file now: all of it, not a piece


def test_what_has_no_such_form_goes_out_as_it_is(site):
    r = site.get("/a.ogg")
    assert r.content == STORED and r.headers["content-type"] == "audio/mpeg"
