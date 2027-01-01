"""Step 9: the acquire pool with a fake site (no network), on the migrated fixture.
Decision B (re-adding a URL) and restart safety (bug 17) included."""

import asyncio
from dataclasses import replace

import pytest
from fastapi.testclient import TestClient

from readaloud.adapters.persistence.sqlite import SqliteStore
from readaloud.adapters.persistence.sqlite.migrator import migrate
from readaloud.adapters.storage.datadir import DataDirStore
from readaloud.apps.server.acquire_pool import GAVE_UP, AcquirePool
from readaloud.apps.server.book_info import fill_in, incomplete
from readaloud.apps.server.compat_app import create_app
from readaloud.apps.server.deps import ServerDeps
from readaloud.base.models import VoicePreset
from readaloud.core.ports.source import ChapterPage, SiteBusy, SourceCapabilities, WorkInfo
from tests.characterization import fixture_data

from .conftest import IMPORT_OPTIONS, _old_schema_db

BOOK = "https://fake.example/book/7.html"


def chapter_url(n):
    return f"https://fake.example/read/7_{n}.html"


class FakeSite:
    id = "fake.example"
    capabilities = SourceCapabilities(has_toc=True, has_cover=True, has_genres=True)
    info, picture = WorkInfo("燈", "https://fake.example/7.jpg", ("都市言情",)), b"\xff\xd8\xff picture"

    def __init__(self, n_chapters=6, fail_at=None):
        self.n, self.fail_at, self.fetched, self.asked = n_chapters, fail_at, [], []

    async def work_info(self, url):
        self.asked.append(url)
        if isinstance(self.info, Exception):
            raise self.info
        return self.info

    async def fetch_cover(self, cover_url):
        self.asked.append(cover_url)
        return self.picture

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


def add(d, tmp_path, **body):
    with TestClient(create_app(d, run_startup_hook=False, pwa_dir=tmp_path / "none", run_acquire_pool=False)) as c:
        return c.post("/api/novels", json={"url": BOOK, "max_chapters": 1, **body}, headers=ALAN).json()["novel_id"]


def work_of(d, nid):
    with d.store.session() as s:
        return s.works.get_work(nid), len(s.works.sections(nid))


def test_a_new_book_gets_its_title_and_cover_from_the_site(tmp_path):
    site = FakeSite()
    d = _setup(tmp_path, site)
    nid = add(d, tmp_path)
    drain(d, site)
    work, chapters = work_of(d, nid)
    assert (work.title, work.original_title, chapters) == ("燈", "燈", 1)
    assert site.asked == [BOOK, "https://fake.example/7.jpg"]
    with TestClient(create_app(d, run_startup_hook=False, pwa_dir=tmp_path / "none", run_acquire_pool=False)) as c:
        url = c.get(f"/api/v2/works/{nid}", headers=ALAN).json()["cover_url"]
        for path in (url, f"/api/novels/{nid}/cover"):
            r = c.get(path, headers=ALAN)
            assert (r.status_code, r.headers["content-type"], r.content) == (200, "image/jpeg", site.picture)
    add(d, tmp_path)                                               # more chapters: nothing is missing any more
    drain(d, site)
    assert len(site.asked) == 2 and work_of(d, nid)[1] == 2


def test_a_typed_title_stays(tmp_path):
    site = FakeSite()
    d = _setup(tmp_path, site)
    nid = add(d, tmp_path, title="Lantern")
    drain(d, site)
    work, _ = work_of(d, nid)
    assert (work.title, work.original_title) == ("Lantern", "燈") and work.cover_key


@pytest.mark.parametrize("trouble", [{"info": ConnectionError("down")}, {"info": WorkInfo()}, {"picture": b"<html>not found"},
                                     {"picture": b"\xff\xd8\xff" + b"0" * 5_000_000}])
def test_a_book_without_a_usable_cover_still_gets_its_chapters(tmp_path, trouble):
    site = FakeSite()
    vars(site).update(trouble)
    d = _setup(tmp_path, site)
    nid = add(d, tmp_path)
    drain(d, site)
    work, chapters = work_of(d, nid)
    assert work.cover_key is None and chapters == 1
    with TestClient(create_app(d, run_startup_hook=False, pwa_dir=tmp_path / "none", run_acquire_pool=False)) as c:
        assert c.get(f"/api/v2/works/{nid}", headers=ALAN).json()["cover_url"] is None
        assert c.get(f"/api/v2/works/{nid}/cover", headers=ALAN).status_code == 404


def test_a_book_gets_the_genre_of_its_site_as_a_tag_once(tmp_path):
    site = FakeSite()
    d = _setup(tmp_path, site)
    nid = add(d, tmp_path)
    drain(d, site)
    with d.store.session() as s:
        assert s.works.tags(nid)[nid] == ["light novel", "urban & romance"]
        s.works.set_tags(nid, [])                                          # somebody takes them off
    assert nid not in [w for w, _ in incomplete(d)]
    site.info = WorkInfo("燈", None, ("其他",))                              # a shelf without English
    with d.store.session() as s:
        other = next(w.id for w in s.works.list_works() if w.id != nid)
    assert asyncio.run(fill_in(d, site, other))
    with d.store.reading() as s:
        assert nid not in s.works.tags() and not any("&" in t for t in s.works.tags(other).get(other, []))
    assert other in [w for w, _ in incomplete(d)]                          # asked again after the next start


def test_a_book_still_without_a_cover_is_asked_about_again_after_a_start(tmp_path):
    site = FakeSite()
    d = _setup(tmp_path, site)
    picture, site.picture = site.picture, b"<html>not found"
    nid = add(d, tmp_path)
    drain(d, site)
    assert work_of(d, nid)[0].cover_key is None
    site.picture = picture

    async def after_a_start(source_for):
        async def no_wait(_):
            pass
        pool = AcquirePool(d, source_for, sleep=no_wait)
        tried = 0
        while await pool.complete_one():
            tried += 1
        return tried

    def not_configured(url):
        raise ValueError("unknown site")

    missing = asyncio.run(after_a_start(not_configured))             # the fixture has books without a cover too
    assert missing >= 1
    assert work_of(d, nid)[0].cover_key is None
    assert asyncio.run(after_a_start(lambda url: site)) == missing
    assert work_of(d, nid)[0].cover_key
    assert asyncio.run(after_a_start(lambda url: site)) == 0


@pytest.mark.parametrize("found, kept", [("燈", "燈"), ("Just a moment...", None), (None, None)])
def test_a_book_from_the_first_app_gets_its_original_title_after_a_start(tmp_path, found, kept):
    site = FakeSite()
    d = _setup(tmp_path, site)
    nid = add(d, tmp_path, title="Lantern")
    drain(d, site)
    with d.store.session() as s:
        s.works.save_work(replace(s.works.get_work(nid), original_title=None))
    before, site.asked, site.info = work_of(d, nid)[0], [], WorkInfo(found, "https://fake.example/7.jpg")

    async def after_a_start():
        async def no_wait(_):
            pass
        pool = AcquirePool(d, lambda url: site, sleep=no_wait)
        while await pool.complete_one():
            pass

    asyncio.run(after_a_start())
    work, _ = work_of(d, nid)
    assert (work.title, work.original_title, work.cover_key) == ("Lantern", kept, before.cover_key)
    assert BOOK in site.asked


def _busy_times(d, site, rounds):
    now = [0.0]
    pool = AcquirePool(d, lambda url: site, delay_s=0, sleep=lambda s: asyncio.sleep(0), clock=lambda: now[0])
    for _ in range(rounds):
        while asyncio.run(pool.run_once()):
            pass
        now[0] += 10_000


def test_a_site_too_busy_for_the_book_page_is_given_up_on(tmp_path):
    site = FakeSite()
    site.info = SiteBusy("busy", 60)
    d = _setup(tmp_path, site)
    nid = add(d, tmp_path)
    _busy_times(d, site, 20)
    assert len(site.asked) == 13 and not site.fetched
    with d.store.reading() as s:
        assert s.acquire.problem(nid) == GAVE_UP


def test_a_cover_the_site_is_too_busy_for_doesnt_keep_the_chapters_waiting(tmp_path):
    site = FakeSite()

    async def fetch_cover(url):
        site.asked.append(url)
        raise SiteBusy("busy", 60)
    site.fetch_cover = fetch_cover
    d = _setup(tmp_path, site)
    nid = add(d, tmp_path)
    _busy_times(d, site, 3)
    work, chapters = work_of(d, nid)
    assert (work.title, work.cover_key, chapters, len(site.asked)) == ("燈", None, 1, 2)
