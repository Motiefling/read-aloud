"""Bookmarks (DESIGN_LOG D46): links to novels on sites that can't be read, on the real routes and database."""

import asyncio

import pytest
from fastapi.testclient import TestClient

from readaloud.apps.server.acquire_pool import AcquirePool
from readaloud.apps.server.book_info import incomplete
from readaloud.apps.server.compat_app import create_app
from readaloud.base.models import Work, WorkSource
from readaloud.base.vocab import AcquireState, WorkKind
from readaloud.core.sources.identity import bookmark_url
from readaloud.core.tags import MAX_TAGS, joined

from .test_acquire_pool import FakeSite
from .test_worker_end_to_end import _server

PORT = {"Tailscale-User-Login": "port@example.com"}
ALAN = {"Tailscale-User-Login": "alan@example.com"}
LINK = "https://www.fake.example/novel.php?id=7"


@pytest.fixture
def api(tmp_path):
    deps, _ = _server(tmp_path)
    deps.sites, deps.site_aliases = ["funs.me"], {"fun8.us": "funs.me"}
    deps.acquire_source = lambda url: FakeSite(n_chapters=3)
    with TestClient(create_app(deps, run_startup_hook=False, pwa_dir=tmp_path / "none", run_acquire_pool=False), headers=PORT) as c:
        c.deps = deps
        yield c


def _keep(api, url=LINK, title=None, who=PORT):
    answer = api.post("/api/v2/bookmarks", json={"url": url, "title": title}, headers=who)
    assert answer.status_code == 200, answer.text
    return answer.json()


def _on_shelf(api, work_id, who=PORT):
    return next((e for e in api.get("/api/v2/library", headers=who).json() if e["work_id"] == work_id), None)


def _retry(api, *ids, who=PORT):
    return api.post("/api/v2/library/retry", json={"work_ids": list(ids)}, headers=who).json()


def _fetch_everything(api):
    async def nothing(_):
        pass
    pool = AcquirePool(api.deps, api.deps.acquire_source, sleep=nothing)
    while asyncio.run(pool.run_once()):
        pass


def _in_catalog(api, work_id):
    return work_id in [w["id"] for w in api.get("/api/v2/catalog?limit=500").json()["works"]]


def test_a_link_is_kept_and_nothing_else_happens(api):
    before = api.get("/api/v2/queue").json()
    made = _keep(api, title=" Lantern Road ")
    assert made["known"] is False
    entry = _on_shelf(api, made["work_id"])
    assert entry["bookmark"] == {"site": "fake.example", "url": LINK, "supported": False} and entry["title"] == "Lantern Road"
    assert api.get(f"/api/v2/works/{made['work_id']}").json()["entry"]["bookmark"] == entry["bookmark"]
    assert api.get("/api/v2/queue").json() == before
    with api.deps.store.reading() as s:
        assert s.acquire.next_pending() is None
    assert not _in_catalog(api, made["work_id"]) and _on_shelf(api, made["work_id"], ALAN) is None


def test_the_query_tells_two_novels_apart(api):
    one, two = _keep(api), _keep(api, "https://fake.example/novel.php?id=8")
    assert one["work_id"] != two["work_id"]
    assert _keep(api, "http://fake.example/novel.php?id=7") == {"work_id": one["work_id"], "known": True}
    assert bookmark_url("https://x.example/#/book/1") != bookmark_url("https://x.example/#/book/2")
    assert bookmark_url("https://x.example/a/#comments") == bookmark_url("https://x.example/a")


def test_two_people_keep_the_same_link(api):
    one = _keep(api)
    assert _keep(api, title="Lantern Road", who=ALAN) == {"work_id": one["work_id"], "known": True}
    assert _on_shelf(api, one["work_id"], ALAN)["title"] == "Lantern Road"      # it had none
    assert api.delete(f"/api/v2/library/{one['work_id']}").status_code == 204
    assert _on_shelf(api, one["work_id"]) is None and _on_shelf(api, one["work_id"], ALAN)


@pytest.mark.parametrize("url, status", [("javascript:alert(1)", 400), ("nonsense", 400), ("https://[", 400), ("https://localhost/x", 400),
                                         ("https://www.funs.me/book/1.html", 409), ("https://fun8.us/book/1.html", 409)])
def test_what_is_no_bookmark(api, url, status):
    assert api.post("/api/v2/bookmarks", json={"url": url}).status_code == status


def test_retry_says_when_a_site_still_cannot_be_read(api):
    id = _keep(api)["work_id"]
    assert _retry(api, id, "no such book") == {"queued": [], "unsupported": [id]}
    assert _on_shelf(api, id)["bookmark"] and id not in [q["work_id"] for q in api.get("/api/v2/queue").json()]


def test_retry_fetches_it_once_its_site_can_be_read(api):
    id = _keep(api)["work_id"]
    other = _keep(api, "https://another.example/1")["work_id"]
    api.deps.sites = ["funs.me", "fake.example"]
    assert _on_shelf(api, id)["bookmark"]["supported"] is True       # it stays a bookmark until somebody retries
    assert _retry(api, id, other) == {"queued": [id], "unsupported": [other]}
    entry = _on_shelf(api, id)
    assert entry["bookmark"] is None and entry["acquire_state"] == "pending" and _in_catalog(api, id)
    assert _retry(api, id) == {"queued": [], "unsupported": []}       # it is on its way already
    _fetch_everything(api)
    entry = _on_shelf(api, id)
    assert (entry["sections"], entry["title"], entry["acquire_state"]) == (3, "燈", "done")
    assert id in [q["work_id"] for q in api.get("/api/v2/queue").json()]


def test_only_the_callers_own_shelf_is_retried(api):
    id = _keep(api)["work_id"]
    api.deps.sites = ["funs.me", "fake.example"]
    assert _retry(api, id, who=ALAN) == {"queued": [], "unsupported": []}


def test_it_is_a_book_like_any_other_after_a_retry(api):
    id = _keep(api, "https://fake.example/novel/7/")["work_id"]
    api.deps.sites, api.deps.site_aliases = ["real.example"], {"fake.example": "real.example"}
    assert _retry(api, id)["queued"] == [id]
    assert api.post("/api/v2/library", json={"url": "https://real.example/novel/7?from=x"}).json()["work_id"] == id


def test_novels_told_apart_by_the_query_stay_apart(api):
    ids = [_keep(api, f"https://fake.example/novel.php?id={n}")["work_id"] for n in (7, 8)]
    api.deps.sites = ["funs.me", "fake.example"]
    assert _retry(api, *ids)["queued"] == ids
    assert all(_on_shelf(api, id)["acquire_state"] == "pending" for id in ids)


@pytest.mark.parametrize("failed", [False, True])
def test_a_book_added_meanwhile_takes_the_bookmarks_place(api, failed):
    id = _keep(api)["work_id"]
    api.put(f"/api/v2/library/{id}/tags", json={"tags": ["later"]})
    api.deps.sites = ["funs.me", "fake.example"]
    book = api.post("/api/novels", json={"url": LINK}, headers=ALAN).json()["novel_id"]
    if failed:
        _fail(api, book)
    assert book != id and _retry(api, id)["queued"] == [id]
    assert _on_shelf(api, id) is None and _on_shelf(api, book)["tags"] == ["later"]
    assert _on_shelf(api, book)["acquire_state"] == "pending"


@pytest.mark.parametrize("private", [False, True])
def test_the_bookmarks_tags_go_along_but_private_ones_stay_private(api, private):
    id = _keep(api)["work_id"]
    api.patch(f"/api/v2/works/{id}/tags", json={"add": ["road"]})
    if private:
        assert api.put(f"/api/v2/works/{id}/visibility", json={"visibility": "private"}).status_code == 200
    api.deps.sites = ["funs.me", "fake.example"]
    book = api.post("/api/novels", json={"url": LINK}, headers=ALAN).json()["novel_id"]
    assert api.patch(f"/api/v2/works/{book}/tags", json={"add": [f"t{i}" for i in range(19)]}).status_code == 200
    _retry(api, id)
    entry = _on_shelf(api, book)
    assert ("road" in entry["catalog_tags"], entry["tags"]) == ((False, ["road"]) if private else (True, []))


def test_joined_tags_never_go_over_the_limit():
    assert joined(["a", "b"], ["b", "c"]) == ["a", "b", "c"]
    assert joined(["a"], map(str, range(30))) == ["a", *map(str, range(MAX_TAGS - 1))]


def test_somebodys_private_link_stays_theirs(api):
    id = _keep(api)["work_id"]
    assert api.put(f"/api/v2/works/{id}/visibility", json={"visibility": "private"}).status_code == 200
    assert api.post("/api/v2/bookmarks", json={"url": LINK, "title": "Mine"}, headers=ALAN).status_code == 404
    assert _on_shelf(api, id)["title"] == "Untitled Novel"


def test_a_bookmark_is_not_looked_up_until_it_is_retried(api):
    id = _keep(api)["work_id"]
    api.deps.sites = ["funs.me", "fake.example"]
    assert id not in [w for w, _ in incomplete(api.deps)]
    _retry(api, id)
    assert id in [w for w, _ in incomplete(api.deps)]


def _fail(api, id):
    with api.deps.store.session() as s:
        AcquirePool(api.deps, api.deps.acquire_source)._finish(s, s.acquire.get(id), "failed", "site down")


def _old_book(api, id, url, site):
    """As the old app left a book it couldn't fetch: failed, and with no request."""
    with api.deps.store.session() as s:
        now = api.deps.now()
        s.works.save_work(Work(id=id, title="Ants", source_lang="zh", kind=WorkKind.WEB_SERIAL, acquire_state=AcquireState.FAILED,
                               created_at=now, updated_at=now))
        s.works.add_source(WorkSource(id, site, url.rstrip("/"), url))
        s.library.ensure_user("port@example.com", now)
        s.library.add_entry("port@example.com", id, now)


def test_a_link_from_the_old_app_is_a_bookmark_too(api):
    _old_book(api, "ants", "https://old.example/index/3/", "old.example")
    assert _on_shelf(api, "ants")["bookmark"]["site"] == "old.example"
    assert _keep(api, "https://old.example/index/3") == {"work_id": "ants", "known": True}


def test_a_site_that_failed_is_not_a_bookmark_but_can_be_retried(api):
    id = api.post("/api/novels", json={"url": "https://funs.me/book/9.html"}).json()["novel_id"]
    _fail(api, id)
    entry = _on_shelf(api, id)
    assert entry["acquire_state"] == "failed" and entry["bookmark"] is None and _in_catalog(api, id)
    assert _retry(api, id)["queued"] == [id] and _on_shelf(api, id)["acquire_state"] == "pending"
    _fetch_everything(api)
    assert _on_shelf(api, id)["sections"] == 3
