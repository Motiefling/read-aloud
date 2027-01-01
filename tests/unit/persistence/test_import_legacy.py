"""The import migration (0002) on small old-schema databases."""

import json
import sqlite3

import pytest

from readaloud.adapters.persistence.sqlite.migrator import MigrationFailed, migrate
from readaloud.apps.cli.db_digest import digest

from .legacy_fixture import OPTIONS, characterization_db, old_db

NOW = "2026-12-10 22:00:00"
T = "2025-01-01 10:00:00"


def _run(db, **opts):
    return migrate(db, now=NOW, options={**OPTIONS, **opts})["import"]


def test_characterization_fixture_imports_cleanly(tmp_path):
    db = characterization_db(tmp_path / "old.db", tmp_path / "data")
    rep = _run(db)
    assert all(v["ok"] for v in rep["invariants"].values()), rep["invariants"]
    con = sqlite3.connect(db)
    # 'local' and '' merge into the main listener (user A) by default (decision 7)
    assert {r[0] for r in con.execute("SELECT id FROM users")} == {"user-a@example.com", "user-b@example.com"}
    assert con.execute("SELECT COUNT(*) FROM library_entries WHERE user_id='user-a@example.com'").fetchone()[0] == 3
    # novel-long is queued: 13 scraped -> translate pending, 8 translated -> render pending, 4 error -> failed
    jobs = dict(con.execute("SELECT stage || ' ' || state, COUNT(*) FROM jobs GROUP BY 1").fetchall())
    assert jobs == {"translate pending": 13 + 3, "render pending": 8, "translate failed": 4}
    # the old shared tags end up on the works (0010), by way of the owner's entries, and each book has one for its kind (0011)
    assert [con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] for t in ("work_tags", "entry_tags", "given_tags")] == [6, 0, 3]
    assert con.execute("SELECT value FROM compat_settings WHERE key='tags_owner'").fetchone()[0] == "user-a@example.com"


def test_keep_local_user_option(tmp_path):
    db = characterization_db(tmp_path / "old.db", tmp_path / "data")
    _run(db, merge_into_owner=[""])
    con = sqlite3.connect(db)
    assert "local" in {r[0] for r in con.execute("SELECT id FROM users")}


def test_two_runs_are_identical(tmp_path):
    a = characterization_db(tmp_path / "a.db", tmp_path / "data_a")
    b = characterization_db(tmp_path / "b.db", tmp_path / "data_b")
    ra, rb = _run(a), _run(b)
    assert json.dumps(ra, sort_keys=True, default=str) == json.dumps(rb, sort_keys=True, default=str)
    assert digest(str(a)) == digest(str(b))


def test_fresh_database_skips_the_import(tmp_path):
    rep = migrate(tmp_path / "new.db", now=NOW, options=OPTIONS)
    assert rep["import"] == {"skipped": "no legacy tables (fresh database)"}


def _dup_db(path):
    con = old_db(path)
    novels = [  # same work twice; B has more audio, so B wins
        ("A", "Copy A", "https://www.funs.me/book/7.html?from=x", 4, 1, None, "completed", 1, "paused", T, T),
        ("B", "Copy B", "https://funs.me/book/7.html", 3, 2, None, "completed", None, None, "2025-02-01 10:00:00", T),
    ]
    con.executemany("INSERT INTO novels VALUES (?,?,?,?,?,?,?,?,?,?,?)", novels)
    ch = []
    def add(nid, n, status, url):
        audio = f"novels/{nid}/chapter_{n:04d}.mp3" if status == "audio_ready" else None
        ch.append((f"{nid}{n}", nid, n, f"t{n}", f"T{n}" if status == "audio_ready" else None, url, audio,
                   60.0 if audio else None, 100 if audio else None, status, None, None, T))
    add("A", 1, "scraped", "u/1"); add("A", 2, "scraped", "u/2"); add("A", 3, "audio_ready", "u/3")
    add("A", 4, "scraped", "u/4")                     # B lacks chapter 4 entirely
    add("B", 1, "audio_ready", "u/1"); add("B", 2, "audio_ready", "u/2"); add("B", 3, "scraped", "u/3")
    con.executemany("INSERT INTO chapters VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)", ch)
    con.executemany("INSERT INTO playback_state VALUES (?,?,?,?,?,?)", [
        ("u", "A", 3, 5.0, 2.0, "2025-03-01 10:00:00"), ("u", "B", 2, 9.0, 2.0, "2025-02-01 10:00:00")])
    con.executemany("INSERT INTO listened_chapters VALUES (?,?,?,?)", [
        ("u", "A", 1, T), ("u", "A", 3, T), ("u", "B", 1, "2024-12-01 10:00:00"), ("u", "B", 9, T)])
    con.executemany("INSERT INTO novel_tags VALUES (?,?)", [("A", "x"), ("B", "y")])
    con.commit()
    con.close()
    return path


def test_duplicate_pair_merges_into_the_copy_with_more_audio(tmp_path):
    db = _dup_db(tmp_path / "dup.db")
    rep = _run(db)
    assert all(v["ok"] for v in rep["invariants"].values()), rep["invariants"]
    (m,) = rep["merges"]
    assert (m["winner"], m["loser"]) == ("B", "A")
    assert (m["mapped_by_url"], m["added_sections"], m["audio_filled"]) == (3, 1, 1)
    con = sqlite3.connect(db)
    assert [r[0] for r in con.execute("SELECT id FROM works")] == ["B"]
    # A's audio for chapter 3 fills B's section 3; A's chapter 4 is added as section 4
    assert con.execute("SELECT audio_key FROM renders WHERE section_id='B3'").fetchone()[0] == "legacy/novels/A/chapter_0003.mp3"
    assert con.execute("SELECT ordinal, number FROM sections WHERE id='A4'").fetchone() == (4, 4)
    # latest progress wins (A's, chapter 3); listened marks combined (earliest time kept); orphan listed
    assert con.execute("SELECT section_id, position_s FROM progress").fetchone() == ("B3", 5.0)
    marks = dict(con.execute("SELECT section_id, listened_at FROM listened_sections").fetchall())
    assert marks == {"B1": "2024-12-01 10:00:00", "B3": T}
    assert rep["orphans"]["listened_dropped"] == [{"novel": "B", "chapter": 9}]
    assert {r[0] for r in con.execute("SELECT tag FROM work_tags")} == {"x", "y", "light novel"}
    # A's paused queue entry is dropped with the merge, and listed
    assert rep["queue"]["dropped_entries_of_merged_copies"][0]["novel"] == "A"
    assert con.execute("SELECT COUNT(*) FROM queue_order").fetchone()[0] == 0
    # counters recomputed because a section was added
    assert con.execute("SELECT total_chapters, processed_chapters FROM compat_work_state").fetchone() == (4, 3)


def test_failed_invariant_rolls_back_and_keeps_the_report(tmp_path, monkeypatch):
    db = _dup_db(tmp_path / "dup.db")
    from readaloud.adapters.persistence.sqlite.legacy_import import checks
    monkeypatch.setattr(checks, "_check_renders", lambda *a: {"ok": False})
    with pytest.raises(MigrationFailed) as e:
        _run(db)
    assert e.value.report["import"]["invariants"]["audio_ready_sections_have_renders"] == {"ok": False}
    con = sqlite3.connect(db)
    assert "legacy_novels" not in {r[0] for r in con.execute("SELECT name FROM sqlite_master")}
