"""A story from AO3 on the real routes and database, its site made up: from the link to the narration."""

import asyncio

import pytest
from fastapi.testclient import TestClient

from readaloud.adapters.sources.registry import book_link, source_for
from readaloud.adapters.sources.sites import ao3
from readaloud.apps.server.acquire_pool import GAVE_UP, MAX_RESTS, WAITING, AcquirePool
from readaloud.apps.server.compat_app import create_app
from readaloud.base.vocab import WorkKind
from readaloud.core.ports.source import SiteBusy
from tests.unit.sources.test_ao3 import CHAPTER, LIST, LOGIN, ONE_SHOT, SCRAPER, STORY, Pages

from .test_bookmarks import _keep, _on_shelf, _retry
from .test_worker_end_to_end import _server, _worker

PORT = {"Tailscale-User-Login": "port@example.com"}
SECOND = ONE_SHOT.replace("<div id=\"chapters\"", '<ul><li class="chapter previous"><a href="/works/12/chapters/101">x</a></li></ul><div id="chapters"')


class Time:
    now = 0.0

    def __call__(self):
        return self.now


@pytest.fixture
def api(tmp_path):
    deps, data = _server(tmp_path)
    pages = Pages({STORY: CHAPTER, f"{STORY}/navigate": LIST, f"{STORY}/chapters/101": CHAPTER, f"{STORY}/chapters/102": SECOND})
    deps.sites, deps.site_aliases = list(SCRAPER.sites), SCRAPER.alias_map()
    deps.read_link = lambda url: book_link(url, SCRAPER)
    deps.acquire_source = lambda url: _open(url, pages)
    with TestClient(create_app(deps, run_startup_hook=False, pwa_dir=tmp_path / "none", run_acquire_pool=False), headers=PORT) as c:
        c.deps, c.pages, c.data, c.time = deps, pages, data, Time()
        yield c


def _open(url, pages):
    source = source_for(url, SCRAPER, fetcher=pages)

    async def close():
        pass
    source.close = close
    return source


def _pool(api):
    async def nothing(_):
        pass
    return AcquirePool(api.deps, api.deps.acquire_source, sleep=nothing, clock=api.time)


def _fetch(api, pool=None):
    pool = pool or _pool(api)
    while asyncio.run(pool.run_once()):
        pass


def _add(api, url=STORY, **more):
    answer = api.post("/api/novels", json={"url": url, **more})
    assert answer.status_code == 200, answer.text
    return answer.json()["novel_id"]


def _work(api, work_id):
    return api.get(f"/api/v2/works/{work_id}").json()


def _jobs(api, work_id):
    with api.deps.store.reading() as s:
        return [(j.stage.value, j.state.value) for x in s.works.sections(work_id) for j in s.queue.jobs_for_section(x.id)]


def test_a_link_to_a_chapter_brings_the_whole_story_without_translating_it(api):
    id = _add(api, f"{STORY}/chapters/102?view_adult=true#workskin")
    _fetch(api)
    work = _work(api, id)
    assert (work["title"], work["original_title"], work["author"], work["kind"], work["source_lang"]) == (
        "The Lantern Keeper", None, "someone", "ao3", "en")
    assert work["catalog_tags"] == ["fan fiction"] and work["visibility"] == "catalog" and work["problem"] is None
    assert work["sources"][0]["page_url"] == STORY
    sections = api.get(f"/api/v2/works/{id}/sections").json()["sections"]
    assert [(x["number"], x["title"], x["status"]) for x in sections] == [(1, "Chapter 1: The Lamp", "translated"), (2, "The Lantern Keeper", "translated")]
    assert _jobs(api, id) == [("render", "pending")] * 2
    for url in (STORY, "https://ao3.org/works/12/chapters/101"):
        assert api.post("/api/v2/library", json={"url": url}).json()["work_id"] == id


def test_the_worker_narrates_it(api):
    id = _add(api)
    _fetch(api)
    w, _ = _worker(api, api.data, {"used": 1000})
    w.prepare()
    for _ in range(60):
        if _work(api, id)["status_counts"].get("audio_ready") == 2:
            break
        w.render_once()
    assert _work(api, id)["status_counts"] == {"audio_ready": 2}


def test_a_chapter_posted_later_is_fetched_alone(api):
    api.pages.pages[f"{STORY}/chapters/101"] = CHAPTER.replace("chapter next", "nothing")
    id = _add(api)
    _fetch(api)
    assert _work(api, id)["sections"] == 1
    api.pages.pages[f"{STORY}/chapters/101"], api.pages.asked = CHAPTER, []
    api.post(f"/api/novels/{id}/add-chapters", json={})
    _fetch(api)
    assert _work(api, id)["sections"] == 2
    assert api.pages.asked == [f"{STORY}/chapters/{n}?view_adult=true" for n in (101, 102)]


def test_a_chinese_story_is_translated(api):
    api.pages.pages[STORY] = CHAPTER.replace('lang="en">English', 'lang="zh">中文-普通话 國語').replace("The Lantern Keeper", "守燈人")
    id = _add(api, max_chapters=1)
    _fetch(api)
    work = _work(api, id)
    assert (work["source_lang"], work["title"], work["original_title"]) == ("zh", "守燈人", "守燈人")
    assert _jobs(api, id) == [("translate", "pending")]


@pytest.mark.parametrize("page, words", [(LOGIN, ao3.LOCKED), (None, ao3.GONE),
                                         (CHAPTER.replace('lang="en">English', 'lang="fr">Français'),
                                          "This book is in French. Only books in English or Chinese can be added so far.")])
def test_a_story_that_cant_be_had_says_why_and_is_asked_for_once(api, page, words):
    good, api.pages.pages[STORY] = api.pages.pages[STORY], page
    id = _add(api)
    _fetch(api)
    work = _work(api, id)
    assert (work["acquire_state"], work["problem"], work["sections"]) == ("failed", words, 0)
    assert work["entry"]["bookmark"] is None and len(api.pages.asked) == 1
    api.pages.pages[STORY] = good                                          # its author opened it to everybody
    assert _retry(api, id)["queued"] == [id]
    assert _work(api, id)["problem"] is None
    _fetch(api)
    assert (_work(api, id)["sections"], _work(api, id)["problem"]) == (2, None)


def test_a_link_that_is_no_story_adds_nothing(api):
    before = len(api.get("/api/v2/library").json())
    for route in ("/api/v2/library", "/api/novels"):
        answer = api.post(route, json={"url": "https://archiveofourown.org/series/5"})
        assert (answer.status_code, answer.json()["detail"]) == (400, ao3.A_SERIES)
    assert len(api.get("/api/v2/library").json()) == before


def test_a_busy_site_is_left_alone_and_then_asked_again(api):
    id, pool, pages = _add(api), _pool(api), api.pages
    real, busy = pages.get, True

    async def get(url, referer=None):
        if busy:
            pages.asked.append(url)
            raise SiteBusy("busy", 60)
        return await real(url, referer)
    pages.get = get
    _fetch(api, pool)
    work = _work(api, id)
    assert len(pages.asked) == 1 and (work["acquire_state"], work["problem"]) == ("pending", WAITING)
    api.time.now += 59
    _fetch(api, pool)
    assert len(pages.asked) == 1
    api.time.now += 1
    _fetch(api, pool)
    assert len(pages.asked) == 2 and pool.resting[id][0] == api.time.now + 60
    busy = False
    api.time.now += 60
    _fetch(api, pool)
    work = _work(api, id)
    assert (work["sections"], work["problem"]) == (2, None) and not pool.resting


def test_a_book_whose_site_was_busy_for_another_one_loses_no_patience(api):
    id, pool = _add(api), _pool(api)

    async def get(url, referer=None):
        raise SiteBusy("busy", 60, asked=False)
    api.pages.get = get
    for _ in range(MAX_RESTS + 3):
        _fetch(api, pool)
        assert pool.resting[id][:2] == (api.time.now + 60, 0)
        api.time.now += 60


def test_every_chapter_gets_a_busy_site_its_patience_back(api):
    id, pool, pages = _add(api), _pool(api), api.pages
    real, last = pages.get, []

    async def get(url, referer=None):
        if url not in last:                                # each page only on the second try
            last.append(url)
            raise SiteBusy("busy", 60)
        last.remove(url)
        return await real(url, referer)
    pages.get = get
    for _ in range(20):
        _fetch(api, pool)
        if id in pool.resting:
            api.time.now = pool.resting[id][0]
    assert _work(api, id)["sections"] == 2 and pages.asked.count(f"{STORY}?view_adult=true") == 1


def test_a_site_that_stays_busy_is_given_up_on(api):
    id, pool = _add(api), _pool(api)

    async def get(url, referer=None):
        api.pages.asked.append(url)
        raise SiteBusy("busy", 60)
    api.pages.get = get
    for _ in range(MAX_RESTS + 3):
        _fetch(api, pool)
        api.time.now += 100_000
    work = _work(api, id)
    assert len(api.pages.asked) == MAX_RESTS + 1 and (work["acquire_state"], work["problem"]) == ("failed", GAVE_UP)


def test_a_very_long_chapter_is_several(api):
    api.deps.uploads = api.deps.uploads.model_copy(update={"max_chapter_chars": 60})
    id = _add(api)
    _fetch(api)
    sections = api.get(f"/api/v2/works/{id}/sections").json()["sections"]
    assert [x["title"] for x in sections] == ["Chapter 1: The Lamp, part 1", "Chapter 1: The Lamp, part 2", "The Lantern Keeper"]
    api.pages.asked = []
    api.post(f"/api/novels/{id}/add-chapters", json={})
    _fetch(api)
    assert _work(api, id)["sections"] == 3 and api.pages.asked == [f"{STORY}/chapters/102?view_adult=true"]


def test_a_bookmark_from_before_becomes_the_story(api):
    known, api.deps.sites = api.deps.sites, ["funs.me"]
    id = _keep(api, f"{STORY}/chapters/102")["work_id"]
    series = _keep(api, "https://archiveofourown.org/series/5")["work_id"]
    api.deps.sites = known
    assert _on_shelf(api, id)["bookmark"]["supported"]
    assert _retry(api, id, series) == {"queued": [id], "unsupported": [series]}
    _fetch(api)
    work = _work(api, id)
    assert (work["kind"], work["source_lang"], work["sections"], work["catalog_tags"]) == (WorkKind.AO3.value, "en", 2, ["fan fiction"])
    assert _add(api) == id


def test_adding_a_bookmarked_link_makes_it_the_story_too(api):
    known, api.deps.sites = api.deps.sites, ["funs.me"]
    id = _keep(api, STORY)["work_id"]
    api.deps.sites = known
    assert _add(api) == id
    _fetch(api)
    work = _work(api, id)
    assert (work["kind"], work["source_lang"], work["catalog_tags"], work["sections"]) == ("ao3", "en", ["fan fiction"], 2)
