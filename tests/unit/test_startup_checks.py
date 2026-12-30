"""The server refuses to start on a missing, unmigrated or (in production) relative database,
and never creates a database file while checking (phase 2b, cutover safety)."""

import pytest

from readaloud.adapters.persistence.sqlite.migrator import migrate
from readaloud.apps.server.startup_checks import StartupRefused, check_database, run_startup_checks
from readaloud.base.config import Settings


def settings(db, data, require_login=True, token="a-test-token-0123456789"):
    return Settings.model_validate({"server": {"database_path": str(db), "data_dir": str(data),
                                               "require_login": require_login},
                                    "internal_api": {"token": token}})


def test_missing_database_is_refused_and_not_created(tmp_path):
    db = tmp_path / "opt" / "read-aloud" / "data" / "audiobooks.db"
    with pytest.raises(StartupRefused, match="does not exist"):
        run_startup_checks(settings(db, tmp_path))
    assert not db.exists() and not db.parent.exists()


def test_unmigrated_or_behind_database_is_refused(tmp_path):
    db = tmp_path / "a.db"
    db.write_bytes(b"")                                   # an empty file, as sqlite would have made
    with pytest.raises(StartupRefused, match="pending migration"):
        run_startup_checks(settings(db, tmp_path))
    migrate(db, now="2026-01-01 00:00:00", target=5)
    with pytest.raises(StartupRefused, match=r"0006_backfill_source_urls.*0007"):
        run_startup_checks(settings(db, tmp_path))
    migrate(db, now="2026-01-01 00:00:00")
    run_startup_checks(settings(db, tmp_path))           # up to date: starts
    assert check_database(db) == []


def test_not_a_database_is_refused(tmp_path):
    db = tmp_path / "a.db"
    db.write_text("not sqlite at all, just some text that is long enough " * 20)
    with pytest.raises(StartupRefused, match="not a readable SQLite database"):
        run_startup_checks(settings(db, tmp_path))


def test_relative_paths_are_refused_in_production_only(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    db = tmp_path / "a.db"
    migrate(db, now="2026-01-01 00:00:00")
    with pytest.raises(StartupRefused, match="database_path is relative"):
        run_startup_checks(settings("./data/audiobooks.db", tmp_path))
    with pytest.raises(StartupRefused, match="data_dir is relative"):
        run_startup_checks(settings(db, "data"))
    # a dev config (no login required) may use project-relative paths; the file must still exist
    with pytest.raises(StartupRefused, match="does not exist"):
        run_startup_checks(settings("dev-data/work/none.db", "dev-data", require_login=False))


def test_build_deps_runs_the_checks(tmp_path):
    from readaloud.apps.server.compat_app import build_deps
    with pytest.raises(StartupRefused, match="does not exist"):
        build_deps(settings(tmp_path / "missing.db", tmp_path))
    assert not (tmp_path / "missing.db").exists()


def test_migrate_cli_create_flag(tmp_path):
    from readaloud.apps.cli.migrate import main
    db = tmp_path / "new.db"
    with pytest.raises(SystemExit, match="does not exist"):
        main(["--db", str(db), "--config", "config.yaml.example"])
    assert main(["--db", str(db), "--create", "--config", "config.yaml.example"]) == 0
    assert check_database(db) == []
    with pytest.raises(SystemExit, match="already exists"):
        main(["--db", str(db), "--create", "--config", "config.yaml.example"])


def test_server_entry_point_exits_78_on_a_missing_database_without_creating_it(tmp_path):
    """The real command, as systemd runs it: prints the reason, exits 78 (no restart loop)."""
    import subprocess
    import sys
    db = tmp_path / "data" / "audiobooks.db"
    cfg = tmp_path / "config.yaml"
    cfg.write_text(f"server:\n  require_login: true\n  data_dir: {tmp_path.as_posix()}\n"
                   f"  database_path: {db.as_posix()}\ninternal_api:\n  token: a-test-token-0123456789\n", encoding="utf-8")
    r = subprocess.run([sys.executable, "-m", "readaloud.apps.server", "--config", str(cfg), "--port", "18999"],
                       capture_output=True, text=True, timeout=120)
    assert r.returncode == 78, r.stderr[-2000:]
    assert "does not exist" in r.stderr
    assert not db.exists()