"""The catalog model (DESIGN_LOG D12): migration 0008, the visibility rules, and /api/v2 never
showing another user's private works; adding a catalog work by URL creates only a library entry."""

import sqlite3

import pytest
from fastapi.testclient import TestClient

from readaloud.apps.server.compat_app import create_app
from readaloud.base.models import Section, Work, WorkSource
from readaloud.base.vocab import AcquireState, Visibility, WorkKind
from readaloud.core.catalog import can_see, default_visibility, visibility_change_refused

from .test_worker_end_to_end import _server

PORT = {"Tailscale-User-Login": "port@example.com"}
ALAN = {"Tailscale-User-Login": "alan@example.com"}
NOW = "2026-12-12 00:00:00"


def test_defaults_and_rules():
    assert default_visibility(WorkKind.WEB_SERIAL) is Visibility.CATALOG
    assert default_visibility(WorkKind.UPLOAD_EPUB) is Visibility.PRIVATE
    w = Work(id="w", title="t", source_lang="zh", kind=WorkKind.UPLOAD_PDF, created_at=NOW, updated_at=NOW,
             visibility=Visibility.PRIVATE, added_by="a")
    assert can_see(w, "a") and not can_see(w, "b")
    assert visibility_change_refused(w, "b", Visibility.CATALOG, 0)                  # not theirs
    assert visibility_change_refused(w, "a", Visibility.CATALOG, 0) is None          # share
    from dataclasses import replace
    shared = replace(w, visibility=Visibility.CATALOG)
    assert "other user" in visibility_change_refused(shared, "a", Visibility.PRIVATE, 2)   # others follow it
    assert visibility_change_refused(shared, "a", Visibility.PRIVATE, 0) is None


@pytest.fixture
def api(tmp_path):
    deps, data = _server(tmp_path)
    with TestClient(create_app(deps, run_startup_hook=False, pwa_dir=tmp_path / "none", run_acquire_pool=False)) as c:
        c.deps = deps
        yield c


def test_0008_makes_migrated_works_catalog_added_by_the_main_listener(api):
    con = sqlite3.connect(api.deps.store.path)
    owner = con.execute("SELECT value FROM compat_settings WHERE key = 'tags_owner'").fetchone()
    rows = con.execute("SELECT DISTINCT visibility, added_by FROM works").fetchall()
    con.close()
    assert owner is not None
    assert rows == [("catalog", owner[0])]


def _private_work(api, owner="alan@example.com"):
    with api.deps.store.session() as s:
        s.library.ensure_user(owner, NOW)
        s.works.save_work(Work(id="priv", title="My own upload", source_lang="en", kind=WorkKind.UPLOAD_EPUB,
                               created_at=NOW, updated_at=NOW, acquire_state=AcquireState.DONE,
                               visibility=default_visibility(WorkKind.UPLOAD_EPUB), added_by=owner))
        s.works.add_source(WorkSource("priv", "upload", "sha256:abc", None))
        s.works.add_section(Section(id="priv-s1", work_id="priv", ordinal=1, number=1, created_at=NOW))
        s.queue.add("priv", NOW)


def test_private_works_are_invisible_to_everyone_else(api):
    _private_work(api)
    mine = api.get("/api/v2/catalog?limit=500", headers=ALAN).json()
    theirs = api.get("/api/v2/catalog?limit=500", headers=PORT).json()
    assert "priv" in [w["id"] for w in mine["works"]] and mine["total"] == theirs["total"] + 1
    assert "priv" not in [w["id"] for w in theirs["works"]]
    item = next(w for w in mine["works"] if w["id"] == "priv")
    assert item["visibility"] == "private" and item["added_by_me"] is True
    assert "priv" not in [w["id"] for w in api.get("/api/v2/works", headers=PORT).json()]
    for path in ("/api/v2/works/priv", "/api/v2/works/priv/sections", "/api/v2/sections/priv-s1",
                 "/api/v2/sections/priv-s1/render", "/api/v2/sections/priv-s1/audio"):
        assert api.get(path, headers=PORT).status_code == 404, path
    assert api.get("/api/v2/works/priv", headers=ALAN).status_code == 200
    assert api.put("/api/v2/library/priv", headers=PORT).status_code == 404
    assert api.post("/api/v2/library", headers=PORT, json={"work_id": "priv"}).status_code == 404
    assert "priv" not in [q["work_id"] for q in api.get("/api/v2/queue", headers=PORT).json()]
    assert "priv" in [q["work_id"] for q in api.get("/api/v2/queue", headers=ALAN).json()]


def test_catalog_filters(api):
    all_ = api.get("/api/v2/catalog?limit=500", headers=PORT).json()
    first = all_["works"][0]
    by_text = api.get("/api/v2/catalog", params={"q": first["title"][:5]}, headers=PORT).json()
    assert first["id"] in [w["id"] for w in by_text["works"]] and by_text["total"] <= all_["total"]
    with api.deps.store.session() as s:
        site = s.works.sources(first["id"])[0].source
    by_site = api.get("/api/v2/catalog", params={"source": site, "limit": 500}, headers=PORT).json()
    assert first["id"] in [w["id"] for w in by_site["works"]]
    assert api.get("/api/v2/catalog", params={"kind": "upload_pdf"}, headers=PORT).json()["total"] == 0
    api.put(f"/api/v2/library/{first['id']}", headers=ALAN)
    shelf = api.get("/api/v2/catalog", params={"in_library": True, "limit": 500}, headers=ALAN).json()
    assert first["id"] in [w["id"] for w in shelf["works"]] and all(w["in_library"] for w in shelf["works"])
    rest = api.get("/api/v2/catalog", params={"in_library": False, "limit": 500}, headers=ALAN).json()
    assert first["id"] not in [w["id"] for w in rest["works"]]
    assert shelf["total"] + rest["total"] == all_["total"]
    page = api.get("/api/v2/catalog", params={"offset": 1, "limit": 2}, headers=PORT).json()
    assert [w["id"] for w in page["works"]] == [w["id"] for w in all_["works"][1:3]]


def _counts(api):
    con = sqlite3.connect(api.deps.store.path)
    out = (con.execute("SELECT COUNT(*) FROM jobs WHERE state IN ('pending', 'leased')").fetchone()[0],
           con.execute("SELECT COUNT(*) FROM acquire_requests").fetchone()[0],
           con.execute("SELECT COUNT(*) FROM queue_order").fetchone()[0])
    con.close()
    return out


def test_adding_a_catalog_url_only_adds_a_library_entry(api):
    work = api.get("/api/v2/works", headers=PORT).json()[0]
    with api.deps.store.session() as s:
        url = s.works.sources(work["id"])[0].identity           # canonical: https, no www
    before = _counts(api)
    variant = url.replace("https://", "http://www.", 1) + "/"         # same work, another spelling of its URL
    r = api.post("/api/v2/library", headers={"Tailscale-User-Login": "new@example.com"}, json={"url": variant})
    assert r.status_code == 200 and r.json()["work_id"] == work["id"]
    assert _counts(api) == before                                     # no jobs, no fetching, no queueing
    lib = api.get("/api/v2/library", headers={"Tailscale-User-Login": "new@example.com"}).json()
    assert [e["work_id"] for e in lib] == [work["id"]]
    r = api.post("/api/v2/library", headers=PORT, json={"url": "https://funs.me/book/999999.html"})
    assert r.status_code == 404 and "not in /api/v2 yet" in r.json()["detail"]
    assert api.post("/api/v2/library", headers=PORT, json={}).status_code == 400


def test_sharing_rules(api):
    _private_work(api)
    assert api.put("/api/v2/works/priv/visibility", headers=PORT, json={"visibility": "catalog"}).status_code == 404
    r = api.put("/api/v2/works/priv/visibility", headers=ALAN, json={"visibility": "catalog"})
    assert r.status_code == 200 and r.json()["visibility"] == "catalog"
    assert api.get("/api/v2/works/priv", headers=PORT).status_code == 200      # now everyone sees it
    assert api.put("/api/v2/works/priv/visibility", headers=PORT, json={"visibility": "private"}).status_code == 403
    api.put("/api/v2/library/priv", headers=PORT)
    r = api.put("/api/v2/works/priv/visibility", headers=ALAN, json={"visibility": "private"})
    assert r.status_code == 409                                       # Port has it on their shelf
    assert api.put("/api/v2/works/priv/visibility", headers=ALAN, json={"visibility": "secret"}).status_code == 422


def test_compat_add_novel_records_who_added_it(api):
    r = api.post("/api/novels", headers=PORT, json={"url": "https://funs.me/book/424242.html", "title": "New"})
    assert r.status_code == 200
    with api.deps.store.session() as s:
        w = s.works.get_work(r.json()["novel_id"])
    assert w.visibility is Visibility.CATALOG and w.added_by == "port@example.com"


def _migrated_to_0007(tmp_path):
    from readaloud.adapters.persistence.sqlite.migrator import migrate
    from tests.characterization import fixture_data
    from .conftest import IMPORT_OPTIONS, _old_schema_db
    db, data = tmp_path / "a.db", tmp_path / "data"
    _old_schema_db(db)
    data.mkdir()
    fixture_data.seed(db, data)
    migrate(db, now=NOW, target=7, options=IMPORT_OPTIONS)
    return db


def test_0008_reports_the_guessed_owner(tmp_path):
    from readaloud.adapters.persistence.sqlite.migrator import migrate
    db = _migrated_to_0007(tmp_path)
    rep = migrate(db, now=NOW, options={"skip_url_backfill": True})["visibility"]
    con = sqlite3.connect(db)
    guess = con.execute("SELECT value FROM compat_settings WHERE key = 'tags_owner'").fetchone()[0]
    con.close()
    assert rep["owner"] == guess and rep["chosen_by"].startswith("guessed")
    assert rep["applied_to"] == rep["works"] > 0


def test_0008_uses_the_given_catalog_owner_and_refuses_an_unknown_one(tmp_path):
    from readaloud.adapters.persistence.sqlite.migrator import MigrationFailed, migrate
    db = _migrated_to_0007(tmp_path)
    con = sqlite3.connect(db)
    users = [r[0] for r in con.execute("SELECT id FROM users ORDER BY id")]
    guess = con.execute("SELECT value FROM compat_settings WHERE key = 'tags_owner'").fetchone()[0]
    con.close()
    other = next(u for u in users if u and u != guess)       # the fixture keeps an empty-id user too
    with pytest.raises(MigrationFailed, match="not a user"):
        migrate(db, now=NOW, options={"catalog_owner": "nobody@example.com"})
    rep = migrate(db, now=NOW, options={"catalog_owner": other})["visibility"]
    assert rep["owner"] == other and rep["chosen_by"].startswith("given") and rep["applied_to"] == rep["works"]
    con = sqlite3.connect(db)
    assert con.execute("SELECT DISTINCT added_by FROM works").fetchall() == [(other,)]
    con.close()
