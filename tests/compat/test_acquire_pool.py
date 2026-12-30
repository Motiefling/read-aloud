"""Step 9: the acquire pool with a fake site (no network), on the migrated fixture.
Decision B (re-adding a URL) and restart safety (bug 17) included."""

import asyncio

from fastapi.testclient import TestClient

from readaloud.adapters.persistence.sqlite import SqliteStore
from readaloud.adapters.persistence.sqlite.migrator import migrate
from readaloud.adapters.storage.datadir import DataDirStore
from readaloud.apps.server.acquire_pool import AcquirePool
from readaloud.apps.server.compat_app import create_app
from readaloud.apps.server.deps import ServerDeps
from readaloud.base.models import VoicePreset
from readaloud.core.ports.source import ChapterPage, SourceCapabilities
from tests.characterization import fixture_data

from .conftest import IMPORT_OPTIONS, _old_schema_db

BOOK = "https://fake.example/book/7.html"


def chapter_url(n):
    return f"https://fake.example/read/7_{n}.html"


class FakeSite:
    id = "fake.example"
    capabilities = SourceCapabilities(has_toc=True)

    def __init__(self, n_chapters=6, fail_at=None):
        self.n, self.fail_at, self.fetched = n_chapters, fail_at, []

    def matches(self, url):
        return "fake.example" in url

    def is_chapter_url(self, url):
        return "/read/" in url

    async def first_chapter_url(self, url):
        return url if self.is_chapter_url(url) else chapter_url(1)

    async def fetch_chapter(self, url):
        n = int(url.rsplit("_", 1)[1].split(".")[0])
        if self.fail_at == n:
            self.fail_at = None
            raise ConnectionError("site down")
        self.fetched.append(n)
        return ChapterPage(url=url, title=f"第{n}章", text=f"第{n}章的第一段。\n第二段。",
                           next_url=chapter_url(n + 1) if n < self.n else None)

    async def next_chapter_url(self, url):
        n = int(url.rsplit("_", 1)[1].split(".")[0])
        return chapter_url(n + 1) if n < self.n else None

    async def close(self):
        pass


def _setup(tmp_path, site):
    db, data = tmp_path / "a.db", tmp_path / "data"
    _old_schema_db(db)
    data.mkdir()
    fixture_data.seed(db, data)
    migrate(db, now="2026-01-01 00:00:00", options=IMPORT_OPTIONS)
    d = ServerDeps(store=SqliteStore(db), files=DataDirStore(data),
                   render_preset=lambda: VoicePreset.single("af_bella", "kokoro", legacy=True),
                   acquire_source=lambda url: site, acquire_delay_s=0)
    return d


def drain(d, site):
    pool = AcquirePool(d, lambda url: site, delay_s=0, sleep=lambda s: asyncio.sleep(0))
    async def go():
        while await pool.run_once():
            pass
    asyncio.run(go())


ALAN = {"Tailscale-User-Login": "alan@example.com"}
PORT = {"Tailscale-User-Login": "port@example.com"}


def test_add_scrape_continue_and_second_user(tmp_path):
    site = FakeSite(n_chapters=6)
    d = _setup(tmp_path, site)
    with TestClient(create_app(d, run_startup_hook=False, pwa_dir=tmp_path / "none", run_acquire_pool=False)) as c:
        nid = c.post("/api/novels", json={"url": BOOK, "title": "Fake", "max_chapters": 3}, headers=ALAN).json()["novel_id"]
    drain(d, site)
    with TestClient(create_app(d, run_startup_hook=False, pwa_dir=tmp_path / "none", run_acquire_pool=False)) as c:
        rows = c.get(f"/api/novels/{nid}/chapters").json()
        assert [(r["chapter_number"], r["status"], r["title"]) for r in rows] == [(1, "scraped", "第1章"), (2, "scraped", "第2章"),
                                                                                 (3, "scraped", "第3章")]
        assert c.get("/api/jobs").json()[0]["current_step"] == "Scraped 3 chapters"
        # the same user adds it again: only chapters past the last are fetched (decision B)
        c.post("/api/novels", json={"url": BOOK, "title": "Fake"}, headers=ALAN)
    drain(d, site)
    assert site.fetched == [1, 2, 3, 4, 5, 6]                     # nothing fetched twice
    with TestClient(create_app(d, run_startup_hook=False, pwa_dir=tmp_path / "none", run_acquire_pool=False)) as c:
        assert [r["chapter_number"] for r in c.get(f"/api/novels/{nid}/chapters").json()] == [1, 2, 3, 4, 5, 6]
        # a second user adding it: a library entry, no scraping, no new jobs
        before = len(site.fetched)
        r = c.post("/api/novels", json={"url": BOOK, "title": "Fake"}, headers=PORT).json()
        assert r["novel_id"] == nid
    drain(d, site)
    assert len(site.fetched) == before
    with d.store.session() as s:
        assert s.library.entry("port@example.com", nid) is not None
        assert s.acquire.get(nid).state == "done"
        # queued work: every new chapter waits for translation
        assert all(any(j.stage.value == "translate" and j.state.value == "pending" for j in s.queue.jobs_for_section(x.id))
                   for x in s.works.sections(nid))
        doc = d.files.read_doc(nid, s.works.sections(nid)[0].id)
        assert [b.text for b in doc.source.blocks] == ["第1章的第一段。", "第二段。"]


def test_a_failure_mid_run_keeps_what_was_stored_and_resumes(tmp_path):
    site = FakeSite(n_chapters=5, fail_at=3)
    d = _setup(tmp_path, site)
    with TestClient(create_app(d, run_startup_hook=False, pwa_dir=tmp_path / "none", run_acquire_pool=False)) as c:
        nid = c.post("/api/novels", json={"url": BOOK, "title": "Fake"}, headers=ALAN).json()["novel_id"]
    pool = AcquirePool(d, lambda url: site, delay_s=0, sleep=lambda s: asyncio.sleep(0))
    asyncio.run(pool.run_once())                                   # fetches 1, 2, then the site fails
    with d.store.session() as s:
        assert [x.number for x in s.works.sections(nid)] == [1, 2]
        req = s.acquire.get(nid)
        assert req.state == "pending" and req.failures == 1
    # "restart": a fresh pool picks the request up and continues after chapter 2
    drain(d, site)
    with d.store.session() as s:
        assert [x.number for x in s.works.sections(nid)] == [1, 2, 3, 4, 5]
    assert site.fetched == [1, 2, 3, 4, 5]
