"""D16: a site's alias domains are the same work. Identity uses the canonical domain (from config),
so the import merges an alias duplicate with the usual merge rule, and adding a URL on an alias
finds the existing work. Domains without aliases are unchanged."""

import sqlite3

import pytest
from fastapi.testclient import TestClient

from readaloud.adapters.persistence.sqlite.migrator import migrate
from readaloud.base.config import ScraperSettings, SiteProfile
from readaloud.core.sources.identity import canonical_url, is_alias, source_of

from .legacy_fixture import OPTIONS, old_db

NOW = "2026-12-13 10:00:00"
T = "2025-01-01 10:00:00"
ALIASES = {"fun8.us": "funs.me", "tw.ttkan.co": "ttkan.co", "cn.ttkan.co": "ttkan.co", "wa01.com": "ttkan.co"}


def test_identity_uses_the_canonical_domain():
    assert canonical_url("https://fun8.us/book/7.html", ALIASES) == "https://funs.me/book/7.html"
    assert canonical_url("http://www.fun8.us/book/7.html/?x=1", ALIASES) == "https://funs.me/book/7.html"
    assert canonical_url("https://wa01.com/novel/chapters/abc", ALIASES) == "https://ttkan.co/novel/chapters/abc"
    assert source_of("https://cn.ttkan.co/x", ALIASES) == "ttkan.co"
    assert is_alias("https://tw.ttkan.co/x", ALIASES) and not is_alias("https://ttkan.co/x", ALIASES)


@pytest.mark.parametrize("url", ["https://funs.me/book/7.html", "https://www.piaotia.com/bookinfo/1/2.html",
                                 "http://dxmwx.org/book/9.html"])
def test_non_alias_domains_are_unchanged(url):
    assert canonical_url(url, ALIASES) == canonical_url(url) and source_of(url, ALIASES) == source_of(url)


def test_alias_map_comes_from_config():
    sc = ScraperSettings(sites={"funs.me": SiteProfile(aliases=["fun8.us"]),
                                "ttkan.co": SiteProfile(aliases=["tw.ttkan.co", "www.wa01.com"]),
                                "piaotia.com": SiteProfile()})
    assert sc.alias_map() == {"fun8.us": "funs.me", "tw.ttkan.co": "ttkan.co", "wa01.com": "ttkan.co"}
    assert ScraperSettings().alias_map() == {}                     # no aliases configured: no change


def _alias_db(path):
    con = old_db(path)
    con.executemany("INSERT INTO novels VALUES (?,?,?,?,?,?,?,?,?,?,?)", [
        # the same novel added on the alias (A, less audio) and the canonical domain (B, more audio)
        ("A", "Copy A", "https://fun8.us/book/7.html", 3, 1, None, "completed", None, None, T, T),
        ("B", "Copy B", "https://funs.me/book/7.html", 3, 2, None, "completed", None, None, "2025-02-01 10:00:00", T),
        # a novel only ever added on an alias: no canonical twin
        ("C", "Copy C", "https://wa01.com/novel/chapters/abc", 1, 0, None, "completed", None, None, T, T),
    ])
    ch = []

    def add(nid, n, status, url):
        audio = f"novels/{nid}/chapter_{n:04d}.mp3" if status == "audio_ready" else None
        ch.append((f"{nid}{n}", nid, n, f"t{n}", f"T{n}" if audio else None, url, audio,
                   60.0 if audio else None, 100 if audio else None, status, None, None, T))
    for n in (1, 2, 3):
        add("A", n, "audio_ready" if n == 3 else "scraped", f"https://fun8.us/mtext/7/{n}.html")
        add("B", n, "audio_ready" if n < 3 else "scraped", f"https://funs.me/mtext/7/{n}.html")
    add("C", 1, "scraped", "https://wa01.com/novel/pagea/abc_1.html")
    con.executemany("INSERT INTO chapters VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)", ch)
    con.executemany("INSERT INTO playback_state VALUES (?,?,?,?,?,?)", [
        ("u", "A", 3, 5.0, 2.0, "2025-03-01 10:00:00"), ("u", "B", 2, 9.0, 2.0, "2025-02-01 10:00:00")])
    con.executemany("INSERT INTO listened_chapters VALUES (?,?,?,?)", [("u", "A", 3, T), ("u", "B", 1, T)])
    con.commit()
    con.close()
    return path


def test_migration_merges_an_alias_duplicate_with_the_usual_rule(tmp_path):
    db = _alias_db(tmp_path / "a.db")
    rep = migrate(db, now=NOW, options={**OPTIONS, "site_aliases": ALIASES})["import"]
    assert all(v["ok"] for v in rep["invariants"].values()), rep["invariants"]
    (m,) = rep["merges"]
    assert (m["winner"], m["loser"], m["via_alias"]) == ("B", "A", True)            # more audio wins
    assert m["mapped_by_url"] == 3 and m["audio_filled"] == 1                        # chapter URLs match via the alias
    al = rep["alias_domains"]
    assert al["merged_into_canonical"] == 1 and al["merges"][0]["identity"] == "https://funs.me/book/7.html"
    assert al["no_canonical_twin"] == [{"work": "C", "added_on": "wa01.com",
                                        "identity": "https://ttkan.co/novel/chapters/abc"}]
    con = sqlite3.connect(db)
    assert sorted(r[0] for r in con.execute("SELECT id FROM works")) == ["B", "C"]
    assert con.execute("SELECT source, identity, added_url FROM work_sources WHERE work_id = 'C'").fetchone() == \
        ("ttkan.co", "https://ttkan.co/novel/chapters/abc", "https://wa01.com/novel/chapters/abc")
    assert con.execute("SELECT section_id, position_s FROM progress").fetchone() == ("B3", 5.0)    # latest wins
    assert {r[0] for r in con.execute("SELECT section_id FROM listened_sections")} == {"B1", "B3"}  # combined
    con.close()


def test_without_aliases_configured_the_copies_stay_apart(tmp_path):
    db = _alias_db(tmp_path / "a.db")
    rep = migrate(db, now=NOW, options=OPTIONS)["import"]
    assert rep["merges"] == [] and rep["alias_domains"]["merged_into_canonical"] == 0
    con = sqlite3.connect(db)
    assert con.execute("SELECT COUNT(*) FROM works").fetchone()[0] == 3
    con.close()


def test_adding_by_an_alias_url_finds_the_canonical_work(tmp_path):
    from readaloud.apps.server.compat_app import create_app
    from tests.compat.test_worker_end_to_end import _server
    deps, _ = _server(tmp_path)
    deps.site_aliases = ALIASES
    h = {"Tailscale-User-Login": "new@example.com"}
    with deps.store.session() as s:                     # novel-long's identity: https://ttkan.co/novel/chapters/long-novel
        before = len(s.works.list_works())
    with TestClient(create_app(deps, run_startup_hook=False, pwa_dir=tmp_path / "none", run_acquire_pool=False)) as c:
        r = c.post("/api/v2/library", headers=h, json={"url": "https://wa01.com/novel/chapters/long-novel"})
        assert r.status_code == 200 and r.json()["work_id"] == "novel-long"
        r = c.post("/api/novels", headers=h, json={"url": "https://www.cn.ttkan.co/novel/chapters/long-novel/"})
        assert r.status_code == 200 and r.json()["novel_id"] == "novel-long"
    with deps.store.session() as s:
        assert len(s.works.list_works()) == before                                  # no second copy
