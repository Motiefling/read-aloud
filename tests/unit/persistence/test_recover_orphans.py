"""Migration 0004: chapter source files without a row become sections (bug 17 recovery)."""

import sqlite3

import pytest

from readaloud.adapters.persistence.sqlite import SqliteStore
from readaloud.adapters.persistence.sqlite.migrator import MigrationFailed, migrate
from tests.characterization import fixture_data

from .legacy_fixture import OPTIONS, characterization_db

NOW = "2026-12-10 22:00:00"
LONG = fixture_data.LONG          # chapters 1-45, queued


def _setup(tmp_path):
    data = tmp_path / "data"
    db = characterization_db(tmp_path / "old.db", data)
    folder = data / "novels" / LONG
    folder.mkdir(parents=True, exist_ok=True)
    for n in (46, 48, 50):                                   # lost rows; 47 and 49 never existed
        (folder / f"chapter_{n:04d}.zh.txt").write_text("第一章 内容", encoding="utf-8")
    (folder / "chapter_0048.en.txt").write_text("it was translated once", encoding="utf-8")
    (folder / "chapter_0051.zh.txt").write_text("", encoding="utf-8")       # empty: skipped
    (data / "novels" / "gone-novel").mkdir()
    (data / "novels" / "gone-novel" / "chapter_0001.zh.txt").write_text("x", encoding="utf-8")
    return db, data


def test_orphan_source_files_become_scraped_sections(tmp_path):
    db, data = _setup(tmp_path)
    opts = {**OPTIONS, "skip_orphan_recovery": False, "orphan_source_dir": str(data / "novels"),
            "skip_url_backfill": True}   # recovered chapters have no URL; 0006 has its own tests
    rep = migrate(db, now=NOW, options=opts)["recovered"]
    assert rep["total_recovered"] == 3
    assert rep["works"][LONG]["numbers"] == "46, 48, 50"
    assert rep["works"][LONG]["with_en_txt"] == 1
    assert rep["skipped_empty_files"] == 1
    assert rep["skipped_folders"]["no_such_novel"] == 1

    with SqliteStore(db).session() as s:
        secs = s.works.sections(LONG)
        assert [x.number for x in secs][-3:] == [46, 48, 50]
        assert [x.ordinal for x in secs] == list(range(1, len(secs) + 1))     # renumbered by chapter number
        recovered = [x for x in secs if x.number in (46, 48, 50)]
        assert all(x.title is None and x.source_ref is None for x in recovered)
        statuses = s.works.statuses(work_id=LONG)
        assert {statuses[x.id] for x in recovered} == {"scraped"}
        # the work is queued, so each recovered chapter waits for translation
        jobs = s.con.execute("SELECT stage, state FROM jobs WHERE section_id IN (%s)" % ",".join("?" * 3),
                             [x.id for x in recovered]).fetchall()
        assert sorted(tuple(j) for j in jobs) == [("translate", "pending")] * 3
        rec = s.works.stage_record(recovered[0].id, "normalize")
        assert rec.output_key == f"legacy/novels/{LONG}/chapter_0046.zh.txt"


def test_runs_once_and_is_deterministic(tmp_path):
    db, data = _setup(tmp_path)
    copy = tmp_path / "copy.db"
    copy.write_bytes(db.read_bytes())
    opts = {**OPTIONS, "skip_orphan_recovery": False, "orphan_source_dir": str(data / "novels"),
            "skip_url_backfill": True}   # recovered chapters have no URL; 0006 has its own tests
    migrate(db, now=NOW, options=opts)
    migrate(copy, now=NOW, options=opts)
    q = "SELECT id, ordinal, number FROM sections ORDER BY id"
    assert sqlite3.connect(db).execute(q).fetchall() == sqlite3.connect(copy).execute(q).fetchall()
    assert migrate(db, now=NOW, options=opts)["applied"] == []


def test_refuses_without_the_folder(tmp_path):
    db, _ = _setup(tmp_path)
    with pytest.raises(MigrationFailed, match="old novels folder"):
        migrate(db, now=NOW, options={**OPTIONS, "skip_orphan_recovery": False})
