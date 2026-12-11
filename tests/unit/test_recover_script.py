"""scripts/recover_orphan_chapters.py on the old-schema fixture: refuses without a backup,
changes nothing in a dry run, inserts scraped rows with --apply, and finds nothing the second time."""

import hashlib
import importlib.util
import shutil
import sqlite3
from pathlib import Path

from tests.characterization import fixture_data
from tests.unit.persistence.legacy_fixture import characterization_db

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "recover_orphan_chapters.py"
spec = importlib.util.spec_from_file_location("recover_orphan_chapters", SCRIPT)
recover = importlib.util.module_from_spec(spec)
spec.loader.exec_module(recover)

LONG = fixture_data.LONG


def _sha(p: Path) -> str:
    return hashlib.sha1(p.read_bytes()).hexdigest()


def _setup(tmp_path):
    data = tmp_path / "data"
    db = characterization_db(tmp_path / "audiobooks.db", data)
    folder = data / "novels" / LONG
    folder.mkdir(parents=True, exist_ok=True)
    for n in (46, 47, 60):
        (folder / f"chapter_{n:04d}.zh.txt").write_text("第一章", encoding="utf-8")
    (folder / "chapter_0061.zh.txt").write_text("", encoding="utf-8")
    backup = tmp_path / "backup.db"
    shutil.copy(db, backup)
    return db, data / "novels", backup


def _args(db, novels, backup=None, apply=False):
    a = ["--db", str(db), "--novels-dir", str(novels)]
    if backup:
        a += ["--backup", str(backup)]
    return a + (["--apply"] if apply else [])


def test_refuses_without_a_real_backup(tmp_path, capsys):
    db, novels, backup = _setup(tmp_path)
    before = _sha(db)
    assert recover.main(_args(db, novels)) == 2
    assert recover.main(_args(db, novels, tmp_path / "missing.db")) == 2
    assert recover.main(_args(db, novels, db)) == 2                     # the database itself
    (tmp_path / "junk.db").write_text("not a database")
    assert recover.main(_args(db, novels, tmp_path / "junk.db")) == 2
    assert _sha(db) == before
    assert "refusing" in capsys.readouterr().err


def test_dry_run_changes_nothing_then_apply_inserts_scraped_rows(tmp_path, capsys):
    db, novels, backup = _setup(tmp_path)
    before = _sha(db)
    assert recover.main(_args(db, novels, backup)) == 0
    out = capsys.readouterr().out
    assert "DRY RUN" in out and "3 chapter rows" in out and "46-47, 60" in out and "1 empty files skipped (61)" in out
    assert _sha(db) == before

    con = sqlite3.connect(db)
    total_before = con.execute("SELECT total_chapters FROM novels WHERE id = ?", (LONG,)).fetchone()[0]
    con.close()
    assert recover.main(_args(db, novels, backup, apply=True)) == 0
    con = sqlite3.connect(db)
    rows = con.execute("SELECT chapter_number, status, title, source_url FROM chapters WHERE novel_id = ? "
                       "AND chapter_number > 45 ORDER BY chapter_number", (LONG,)).fetchall()
    assert rows == [(46, "scraped", None, None), (47, "scraped", None, None), (60, "scraped", None, None)]
    assert con.execute("SELECT total_chapters FROM novels WHERE id = ?", (LONG,)).fetchone()[0] == total_before + 3
    con.close()

    capsys.readouterr()
    assert recover.main(_args(db, novels, backup)) == 0
    assert "0 chapter rows" in capsys.readouterr().out
