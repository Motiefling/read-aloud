"""Starting a novel at a chapter number (D49): the ones before it are listed without being fetched, and can be hidden
or fetched later. Through the real server with a made-up site."""

import asyncio

import pytest
from fastapi.testclient import TestClient

from readaloud.apps.server.acquire_pool import AcquirePool
from readaloud.apps.server.compat_app import create_app
from readaloud.base.vocab import Stage
from readaloud.core.ports.source import SourceCapabilities, TocEntry

from .test_acquire_pool import ALAN, BOOK, PORT, FakeSite, _setup, chapter_url


class ListedSite(FakeSite):
    """Lists its chapters, with the newest one above the list too, as some sites do."""

    async def table_of_contents(self, url):
        self.asked.append("list")
        every = [TocEntry(chapter_url(n), f"第{n}章") for n in range(1, self.n + 1)]
        return [every[-1], *every]


class UnlistedSite(FakeSite):
    capabilities = SourceCapabilities()


@pytest.fixture
def world(tmp_path, request):
    site = getattr(request, "param", ListedSite)(n_chapters=60)
    d = _setup(tmp_path, site)
    d.ready_ahead = 10
    with TestClient(create_app(d, run_startup_hook=False, pwa_dir=tmp_path / "none", run_acquire_pool=False)) as api:
        api.d, api.site = d, site
        yield api


def _pool(api):
    return AcquirePool(api.d, lambda url: api.site, delay_s=0, sleep=lambda s: asyncio.sleep(0))


def _drain(api, pool=None):
    pool = pool or _pool(api)

    async def go():
        while await pool.run_once() or await pool.fill_one():
            pass
    asyncio.run(go())


def _add(api, start, chapters=3, who=ALAN, code=200):
    r = api.post("/api/novels", json={"url": BOOK, "title": "Fake", "max_chapters": chapters, "start_number": start}, headers=who)
    assert r.status_code == code, r.text
    return r.json().get("novel_id")


def _work(api, id, who=ALAN):
    return api.get(f"/api/v2/works/{id}", headers=who).json()


def _sections(api, id, **params):
    return api.get(f"/api/v2/works/{id}/sections", params=params, headers=ALAN).json()["sections"]


def _get(api, id, chapters=None, code=200):
    r = api.post(f"/api/v2/works/{id}/skipped", json={"chapters": chapters}, headers=ALAN)
    assert r.status_code == code, r.text
    return r.json()


def _jobs(api, id, stage, hint=None):
    with api.d.store.reading() as s:
        return [x.number for x in s.works.sections(id) for j in s.queue.active_jobs(x.id)
                if j.stage is stage and hint in (None, j.priority_hint)]


@pytest.mark.parametrize("world", [ListedSite, UnlistedSite], indirect=True)
def test_starts_at_the_chapter_and_lists_the_ones_before(world):
    id = _add(world, 41)
    _drain(world)
    sections = _sections(world, id)
    assert [x["number"] for x in sections] == list(range(1, 44))
    assert [x["number"] for x in sections if not x["skipped"]] == [41, 42, 43] and sections[40]["source_url"] == chapter_url(41)
    assert (sections[3]["title"], sections[3]["status"], sections[3]["stages"]) == ("第4章", "pending", {})
    work = _work(world, id)
    assert (work["sections"], work["skipped"], work["start"]) == (43, {"count": 40, "hidden": False}, 41)
    assert _jobs(world, id, Stage.TRANSLATE) == [41, 42, 43] and not _jobs(world, id, Stage.ACQUIRE)
    assert world.site.fetched[-3:] == [41, 42, 43]
    if world.site.capabilities.has_toc:
        assert world.site.fetched == [41, 42, 43]                 # of the others, not one page was read
    with world.d.store.reading() as s:                            # the chapters ahead start there too
        assert [(p.first, p.through) for p in s.queue.plans(id)] == [(40, 50)]
    assert [x["number"] for x in _sections(world, id, skipped=False)] == [41, 42, 43]


def test_more_chapters_go_on_at_the_end(world):
    id = _add(world, 41)
    _drain(world)
    world.post(f"/api/novels/{id}/add-chapters", json={"max_chapters": 2}, headers=ALAN)
    _drain(world)
    assert world.site.fetched == [41, 42, 43, 44, 45] and _work(world, id)["skipped"]["count"] == 40


def test_a_failure_while_listing_or_fetching_goes_on_where_it_was(tmp_path, world):
    world.site.capabilities, world.site.fail_at = SourceCapabilities(), 20        # page by page, and page 20 fails
    id = _add(world, 41)
    _drain(world)
    assert world.site.fetched == list(range(1, 44)) and _work(world, id)["skipped"]["count"] == 40
    world.site.fail_at = 42
    with world.d.store.session() as s:
        s.acquire.request(id, remaining=3, start_url=chapter_url(44), requested_by=None, now=world.d.now())
    world.site.fail_at = 45
    _drain(world)
    assert world.site.fetched[-3:] == [44, 45, 46]                # from a link, and the rest after the failure


@pytest.mark.parametrize("world", [ListedSite, UnlistedSite], indirect=True)
def test_a_number_past_the_end_starts_at_the_last_chapter(world):
    id = _add(world, 500)
    _drain(world)
    assert world.site.fetched[-1] == 60 and _jobs(world, id, Stage.TRANSLATE) == [60] and _work(world, id)["skipped"]["count"] == 59
    _add(world, 0, code=422)


def test_skipped_chapters_can_be_fetched_later(world):
    id = _add(world, 41)
    _drain(world)
    out = _get(world, id, "1-25")
    assert out == {"count": 15, "hidden": False, "asked": 25}
    assert _jobs(world, id, Stage.ACQUIRE, 1) == list(range(1, 11)) and len(_jobs(world, id, Stage.ACQUIRE)) == 25
    assert _sections(world, id)[0]["status"] == "pending" and not _sections(world, id)[0]["skipped"]
    _drain(world)
    assert world.site.fetched[3:] == list(range(1, 11))           # 10 are kept ready; the rest waits for a listener
    assert _jobs(world, id, Stage.TRANSLATE, 1) == list(range(1, 11))
    first = _sections(world, id)[0]
    assert first["status"] == "scraped" and first["number"] == 1
    with world.d.store.reading() as s:
        assert world.d.files.read_doc(id, first["id"]).source.blocks[0].text == "第1章的第一段。"
        assert len(s.works.sections(id)) == 43
    world.put(f"/api/novels/{id}/playback", json={"chapter_number": 6, "position_seconds": 1}, headers=ALAN)
    _drain(world)
    assert world.site.fetched[-6:] == list(range(11, 17))         # they listen there now, 10 ahead of chapter 6


def test_asking_for_what_is_not_there(world):
    id = _add(world, 41)
    _drain(world)
    assert "isn’t clear" in _get(world, id, "five", code=400)["detail"]
    assert "this book has 40 chapters" in _get(world, id, "77", code=400)["detail"]
    _get(world, id, "3")
    assert _get(world, id, "3")["asked"] == 0
    assert _get(world, id)["asked"] == 39


def test_a_chapter_the_site_does_not_give_can_be_tried_again(world):
    id = _add(world, 41)
    _drain(world)
    _get(world, id, "7")
    pool, world.site.fail_at = _pool(world), 7
    asyncio.run(pool.fill_one())
    assert _jobs(world, id, Stage.ACQUIRE) == [7]                 # once is no failure
    for _ in range(2):
        world.site.fail_at = 7
        asyncio.run(pool.fill_one())
    assert _sections(world, id)[6]["status"] == "error"
    assert world.post(f"/api/novels/{id}/chapters/7/retry", headers=ALAN).status_code == 200
    _drain(world)
    assert _sections(world, id)[6]["status"] == "scraped"


def test_skipped_ones_wait_while_the_book_is_out_of_the_queue(world):
    id = _add(world, 41)
    _drain(world)
    _get(world, id, "1-5")
    world.delete(f"/api/queue/{id}", headers=ALAN)
    _drain(world)
    assert world.site.fetched == [41, 42, 43] and _work(world, id)["skipped"]["count"] == 40
    _get(world, id, "1-5")
    _drain(world)
    assert world.site.fetched[3:] == [1, 2, 3, 4, 5]


def test_hiding_them_is_personal(world):
    id = _add(world, 41)
    _drain(world)
    url = f"/api/v2/works/{id}/skipped"
    assert world.put(url, json={"hidden": True}, headers=ALAN).json() == {"count": 40, "hidden": True}
    assert _work(world, id)["skipped"]["hidden"] and not _work(world, id, PORT)["skipped"]["hidden"]
    assert not world.put(url, json={"hidden": False}, headers=ALAN).json()["hidden"]


def test_private_books_stay_private(world):
    id = _add(world, 41)
    _drain(world)
    with world.d.store.session() as s:
        s.works.set_visibility(id, "private", world.d.now())
    assert world.post(f"/api/v2/works/{id}/skipped", json={}, headers=PORT).status_code == 404
    assert world.put(f"/api/v2/works/{id}/skipped", json={"hidden": True}, headers=PORT).status_code == 404


def test_chapters_on_their_way_count_as_work_to_do(world):
    """They are far before the stretch that is kept ready, so nothing else would say that something is being made."""
    id = _add(world, 41)
    _drain(world)
    with world.d.store.session() as s:                            # the chapters it has are finished
        s.con.execute("UPDATE jobs SET state = 'done'")
        voice = s.works.ensure_preset(world.d.render_preset(), world.d.now())
        s.con.execute("INSERT INTO renders (section_id, preset_hash, input_hash, audio_key, alignment, created_at) SELECT id, ?, 'h', 'a.mp3', 'none', '2026-01-01' "
                      "FROM sections WHERE number > 40", (voice,))

    def queue():
        return next(x for x in world.get("/api/v2/queue", headers=ALAN).json() if x["work_id"] == id)

    assert (_work(world, id)["status_counts"], queue()["to_do"]) == ({"pending": 40, "audio_ready": 3}, 0)
    _get(world, id, "1-2")
    assert _work(world, id)["status_counts"] == {"pending": 38, "fetching": 2, "audio_ready": 3}
    assert (queue()["to_do"], queue()["soon"]) == (2, 2)
    _drain(world)
    assert _work(world, id)["status_counts"] == {"pending": 38, "scraped": 2, "audio_ready": 3} and queue()["to_do"] == 2
