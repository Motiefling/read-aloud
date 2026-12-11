import sqlite3

from readaloud.adapters.persistence.sqlite.connection import split_statements
from readaloud.adapters.persistence.sqlite.migrator import available, migrate

NEW_TABLES = {
    "works", "work_sources", "sections", "stage_records", "voice_presets", "renders",
    "replacement_rules", "users", "library_entries", "entry_tags", "listened_sections",
    "progress", "notes", "user_settings", "queue_order", "jobs",
    "compat_work_state", "compat_jobs", "compat_settings", "schema_version",
}


def _tables(path):
    con = sqlite3.connect(path)
    try:
        return {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    finally:
        con.close()


def test_migrations_start_with_the_legacy_rename():
    assert [m.version for m in available()][:2] == [0, 1]


def test_0001_creates_every_table_empty(tmp_path):
    db = tmp_path / "x.db"
    report = migrate(db, now="2026-01-01 00:00:00", target=1)
    assert report["applied"] == ["0000_legacy_rename", "0001_initial"]
    assert NEW_TABLES <= _tables(db)
    con = sqlite3.connect(db)
    for t in NEW_TABLES - {"schema_version"}:
        assert con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] == 0, t
    assert con.execute("SELECT version, name, applied_at FROM schema_version").fetchall() == [
        (0, "legacy_rename", "2026-01-01 00:00:00"), (1, "initial", "2026-01-01 00:00:00")]
    con.close()


def test_rerun_is_a_no_op(tmp_path):
    db = tmp_path / "x.db"
    migrate(db, now="2026-01-01 00:00:00", target=1)
    assert migrate(db, now="2026-01-02 00:00:00", target=1)["applied"] == []


def test_dry_run_rolls_everything_back(tmp_path):
    db = tmp_path / "x.db"
    report = migrate(db, now="2026-01-01 00:00:00", target=1, dry_run=True)
    assert report["applied"] == ["0000_legacy_rename", "0001_initial"]
    assert _tables(db) == set()


def test_queue_positions_are_unique_and_null_render_keys_cannot_slip_past(tmp_path):
    db = tmp_path / "x.db"
    migrate(db, now="2026-01-01 00:00:00", target=1)
    con = sqlite3.connect(db)
    t = "2026-01-01 00:00:00"
    con.execute("INSERT INTO works (id, title, source_lang, kind, created_at, updated_at) VALUES "
                "('a','A','zh','web_serial',?,?), ('b','B','zh','web_serial',?,?)", (t, t, t, t))
    con.execute("INSERT INTO queue_order (work_id, position, updated_at) VALUES ('a', 1, ?)", (t,))
    try:
        con.execute("INSERT INTO queue_order (work_id, position, updated_at) VALUES ('b', 1, ?)", (t,))
        raise AssertionError("duplicate position accepted")
    except sqlite3.IntegrityError:
        pass
    con.execute("INSERT INTO sections (id, work_id, ordinal, created_at) VALUES ('s','a',1,?)", (t,))
    row = ("s", "translate", "translate", "pending", "h", "c", t, t)
    con.execute("INSERT INTO jobs (id, section_id, stage, pool, state, input_hash, config_hash, "
                "created_at, updated_at) VALUES ('j1', ?, ?, ?, ?, ?, ?, ?, ?)", row)
    try:
        con.execute("INSERT INTO jobs (id, section_id, stage, pool, state, input_hash, config_hash, "
                    "created_at, updated_at) VALUES ('j2', ?, ?, ?, ?, ?, ?, ?, ?)", row)
        raise AssertionError("duplicate job accepted")
    except sqlite3.IntegrityError:
        pass


def test_split_statements_keeps_semicolons_in_strings():
    stmts = split_statements("-- c\nCREATE TABLE a (x TEXT DEFAULT ';');\nSELECT 1;\n")
    assert stmts == ["CREATE TABLE a (x TEXT DEFAULT ';');", "SELECT 1;"]


def test_old_tables_are_renamed_not_dropped(tmp_path):
    db = tmp_path / "old.db"
    con = sqlite3.connect(db)
    con.executescript("CREATE TABLE novels (id TEXT PRIMARY KEY);"
                      "CREATE TABLE notes (id TEXT PRIMARY KEY, novel_id TEXT REFERENCES novels(id));"
                      "INSERT INTO novels VALUES ('n'); INSERT INTO notes VALUES ('x', 'n');")
    con.close()
    report = migrate(db, now="2026-01-01 00:00:00", target=1)
    assert report["legacy_renamed"] == ["novels", "notes"]
    con = sqlite3.connect(db)
    assert con.execute("SELECT * FROM legacy_notes").fetchall() == [("x", "n")]
    assert con.execute("SELECT COUNT(*) FROM notes").fetchone()[0] == 0
    fk = con.execute("PRAGMA foreign_key_list(legacy_notes)").fetchall()
    assert fk[0][2] == "legacy_novels"
