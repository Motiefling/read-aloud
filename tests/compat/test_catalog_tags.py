"""Tags and order in the catalog (DESIGN_LOG D44, D47, D48)."""

import importlib
import sqlite3

import pytest

from readaloud.adapters.persistence.sqlite.migrator import migrate
from readaloud.apps.server.give_tags import give_tags
from readaloud.base.vocab import WorkKind
from readaloud.core.given_tags import kind_tags
from tests.characterization import fixture_data

from .conftest import IMPORT_OPTIONS, _old_schema_db


from .test_catalog import ALAN, NOW, PORT, _private_work, api as _api  # noqa: F401


@pytest.fixture
def api(_api):  # noqa: F811
    """Without the fixture's own catalog tags."""
    with _api.deps.store.session() as s:
        for w in s.works.list_works():
            s.works.set_tags(w.id, [])
    return _api


def _share(api, who, work_id, **change):  # noqa: F811
    return api.patch(f"/api/v2/works/{work_id}/tags", headers=who, json=change)


def _catalog(api, who, **asked):  # noqa: F811
    r = api.get("/api/v2/catalog", params={"limit": 500, **asked}, headers=who)
    assert r.status_code == 200, r.text
    return r.json()


def _tags(api, who):  # noqa: F811
    return {t["tag"]: t["works"] for t in api.get("/api/v2/catalog/tags", headers=who).json()}


def _tag(api, who, **by_work):  # noqa: F811
    for work_id, tags in by_work.items():
        api.put(f"/api/v2/library/{work_id}", headers=who)
        assert api.put(f"/api/v2/library/{work_id}/tags", headers=who, json={"tags": tags}).status_code == 200


def test_must_have_and_must_not_have(api):  # noqa: F811
    works = [w["id"] for w in _catalog(api, ALAN)["works"]]
    _tag(api, ALAN, **{w: [] for w in works})
    a, b, *others = works
    _tag(api, ALAN, **{a: ["chinese", "cultivation"], b: ["chinese"]})
    assert _tags(api, ALAN) == {"chinese": 2, "cultivation": 1}
    found = lambda **asked: {w["id"] for w in _catalog(api, ALAN, **asked)["works"]}  # noqa: E731
    assert found(tag="chinese") == {a, b} and found(tag=["chinese", "cultivation"]) == found(tag=["cultivation"] * 2) == {a}
    assert found(tag="chinese", without="cultivation") == {b} and found(without=["chinese", "cultivation"]) == set(others)
    assert found(tag="unknown") == set() and _catalog(api, ALAN, tag="chinese", limit=1)["total"] == 2
    assert {w["id"]: w["tags"] for w in _catalog(api, ALAN)["works"]}[a] == ["chinese", "cultivation"]


def test_tags_are_the_callers_own(api):  # noqa: F811
    a = _catalog(api, PORT)["works"][0]["id"]
    _tag(api, ALAN, **{a: ["alans"]})
    assert "alans" not in _tags(api, PORT) and _catalog(api, PORT, tag="alans")["total"] == 0
    assert _catalog(api, PORT, without="alans")["total"] == _catalog(api, PORT)["total"]
    assert all("alans" not in w["tags"] for w in _catalog(api, PORT)["works"])


def test_a_tag_goes_with_the_book_off_the_shelf(api):  # noqa: F811
    a = _catalog(api, PORT)["works"][0]["id"]
    api.put(f"/api/v2/library/{a}", headers=ALAN)
    api.put(f"/api/v2/library/{a}/tags", headers=ALAN, json={"tags": ["only here"]})
    api.delete(f"/api/v2/library/{a}", headers=ALAN)
    assert "only here" not in _tags(api, ALAN) and _catalog(api, ALAN, tag="only here")["total"] == 0


def test_sorting(api):  # noqa: F811
    _private_work(api)
    by_title = [w["title"].lower() for w in _catalog(api, ALAN)["works"]]
    assert by_title == sorted(by_title)
    longest = [w["sections"] for w in _catalog(api, ALAN, sort="longest")["works"]]
    assert longest == sorted(longest, reverse=True) and len(set(longest)) > 1
    assert _catalog(api, ALAN, sort="newest")["works"][0]["id"] == "priv"      # the fixture's books are older
    assert _catalog(api, ALAN, sort="oldest")["works"][-1]["id"] == "priv"
    api.put("/api/v2/library/priv", headers=ALAN)
    api.put("/api/v2/library/priv/progress", headers=ALAN, json={"section_id": "priv-s1", "position_s": 1})
    assert _catalog(api, ALAN, sort="played")["works"][0]["id"] == "priv"
    assert api.get("/api/v2/catalog?sort=random", headers=ALAN).status_code == 422


def test_catalog_tags_are_everybodys_and_filter_together_with_own_ones(api):  # noqa: F811
    a, b = [w["id"] for w in _catalog(api, PORT)["works"]][:2]
    assert _share(api, ALAN, a, add=["  Chinese ", "cultivation"]).json() == {"catalog_tags": ["chinese", "cultivation"]}
    _share(api, PORT, b, add=["chinese"])
    _tag(api, PORT, **{a: ["favourite", "chinese"]})
    assert _tags(api, PORT) == {"chinese": 2, "cultivation": 1, "favourite": 1}          # in both: counted once
    assert _tags(api, ALAN) == {"chinese": 2, "cultivation": 1}
    assert [w["id"] for w in _catalog(api, PORT, tag=["chinese", "favourite"])["works"]] == [a]
    assert [w["id"] for w in _catalog(api, ALAN, tag="chinese", without="cultivation")["works"]] == [b]
    shown = next(w for w in _catalog(api, PORT)["works"] if w["id"] == a)
    assert (shown["catalog_tags"], shown["tags"]) == (["chinese", "cultivation"], ["chinese", "favourite"])
    mine = next(e for e in api.get("/api/v2/library", headers=PORT).json() if e["work_id"] == a)
    assert mine["catalog_tags"] == shown["catalog_tags"] and api.get(f"/api/v2/works/{a}", headers=ALAN).json()["catalog_tags"] == shown["catalog_tags"]
    shared = {t["tag"]: t["shared"] for t in api.get("/api/v2/catalog/tags", headers=PORT).json()}
    assert shared == {"chinese": True, "cultivation": True, "favourite": False}
    assert _share(api, PORT, a, remove=["Cultivation"]).json() == {"catalog_tags": ["chinese"]}
    assert _share(api, PORT, a, add=["x" * 41]).status_code == 400


def test_nobody_else_sees_or_changes_the_tags_of_a_private_book(api):  # noqa: F811
    _private_work(api)
    assert _share(api, ALAN, "priv", add=["secret"]).status_code == 200
    assert _share(api, PORT, "priv", add=["x"]).status_code == 404
    assert "secret" in _tags(api, ALAN) and "secret" not in _tags(api, PORT)


def test_0010_gives_the_first_apps_tags_back_to_everybody(tmp_path):
    db, data = tmp_path / "a.db", tmp_path / "data"
    _old_schema_db(db)
    data.mkdir()
    fixture_data.seed(db, data)
    migrate(db, now=NOW, target=9, options=IMPORT_OPTIONS)
    con = sqlite3.connect(db)
    owner = con.execute("SELECT value FROM compat_settings WHERE key = 'tags_owner'").fetchone()[0]
    before = set(con.execute("SELECT e.work_id, t.tag FROM entry_tags t JOIN library_entries e ON e.id = t.entry_id"))
    untagged, entry = con.execute("SELECT work_id, id FROM library_entries WHERE user_id = ? AND id NOT IN (SELECT entry_id FROM entry_tags)", (owner,)).fetchone()
    other = con.execute("SELECT id FROM library_entries WHERE user_id <> ?", (owner,)).fetchone()[0]
    con.executemany("INSERT INTO entry_tags VALUES (?, ?)", [(entry, "chinese"), (entry, "only mine"), (other, "chinese")])
    con.commit()
    report = migrate(db, now=NOW, target=10)["work_tags"]
    assert set(con.execute("SELECT work_id, tag FROM work_tags")) == before | {(untagged, "chinese")}
    assert set(con.execute("SELECT entry_id, tag FROM entry_tags")) == {(entry, "only mine"), (other, "chinese")}
    assert report == {"moved_to_the_catalog": len(before) + 1, "still_personal": 2}
    con.close()


def test_0011_gives_the_books_that_are_there_the_tag_for_their_kind(tmp_path):
    db, data = tmp_path / "a.db", tmp_path / "data"
    _old_schema_db(db)
    data.mkdir()
    fixture_data.seed(db, data)
    migrate(db, now=NOW, target=10, options=IMPORT_OPTIONS)
    con = sqlite3.connect(db)
    a, b, c, *_ = [r[0] for r in con.execute("SELECT id FROM works ORDER BY id")]
    con.execute("UPDATE works SET kind = 'upload_pdf' WHERE id = ?", (a,))
    con.execute("UPDATE works SET removed_at = ? WHERE id = ?", (NOW, b))
    con.execute("INSERT INTO work_tags VALUES (?, 'light novel')", (c,))        # somebody typed it already
    con.commit()
    before = set(con.execute("SELECT work_id, tag FROM work_tags"))
    report = migrate(db, now=NOW)["given_tags"]
    assert set(con.execute("SELECT work_id, tag FROM work_tags")) - before == {(a, "pdf")}
    assert set(con.execute("SELECT work_id, tag FROM given_tags")) == {(a, "pdf"), (c, "light novel")}
    assert report == {"light novel": 1, "epub": 0, "mobi": 0, "pdf": 1}
    con.close()


def test_a_kind_has_the_same_tag_in_0011_as_for_a_new_book():
    of_0011 = importlib.import_module("readaloud.adapters.persistence.sqlite.migrations.0011_given_tags").KINDS
    later = {WorkKind.AO3}                # no book was of this kind yet when 0011 ran
    assert {k.value: kind_tags(k)[0] for k in WorkKind if kind_tags(k) and k not in later} == of_0011


def test_a_given_tag_that_was_taken_off_stays_off(api):
    a = _catalog(api, PORT)["works"][0]["id"]
    for given, shown in ((["fantasy"], ["fantasy"]), (["fantasy", "pdf"], ["pdf"])):
        with api.deps.store.session() as s:
            give_tags(s, a, given)
        assert api.get(f"/api/v2/works/{a}", headers=ALAN).json()["catalog_tags"] == shown
        _share(api, ALAN, a, remove=["fantasy"])
