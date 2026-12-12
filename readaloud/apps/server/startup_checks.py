"""Checks before the server serves anything (cutover safety, phase 2b).

The server never creates a database. SQLite would silently make an empty file at a wrong path
(a different install folder, a relative path resolved from somewhere else), and the app would
come up with no novels. So it refuses to start when:

- the database file doesn't exist (create one on purpose with the migrate CLI's ``--create``);
- it exists but isn't migrated, or has pending migrations (run the migrate CLI first);
- in production (``server.require_login`` on), ``database_path`` or ``data_dir`` is relative:
  a relative path depends on the folder the service starts in.

The database is opened read-only for the check, so checking can't create or change it.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path

from ...adapters.persistence.sqlite.migrator import pending


EXIT_CODE = 78      # EX_CONFIG; the systemd unit has RestartPreventExitStatus=78, so no restart loop


class StartupRefused(SystemExit):
    """The reason the server won't start. ``python -m readaloud.apps.server`` prints it and exits
    with ``EXIT_CODE``."""


def check_database(db: Path) -> list[str]:
    """The pending migration names (empty = up to date); raises if missing or unreadable."""
    if not db.is_file():
        raise StartupRefused(
            f"refusing to start: the database {db} does not exist. The server never creates one, so a wrong "
            f"path can't come up as an empty library. Check server.database_path; for a new database run "
            f"python -m readaloud.apps.cli.migrate --db {db} --create")
    try:
        con = sqlite3.connect(f"file:{db.as_posix()}?mode=ro", uri=True)
        try:
            todo = pending(con)
        finally:
            con.close()
    except sqlite3.DatabaseError as e:
        raise StartupRefused(f"refusing to start: {db} is not a readable SQLite database ({e})") from e
    return [f"{m.version:04d}_{m.name}" for m in todo]


def run_startup_checks(settings) -> None:
    s = settings.server
    if s.require_login:
        for name, value in (("server.database_path", s.database_path), ("server.data_dir", s.data_dir)):
            if not Path(value).is_absolute():
                raise StartupRefused(f"refusing to start: {name} is relative ({value!r}). In production "
                                     "(require_login on) it must be absolute, so the folder the service starts "
                                     "in can't change which database or data folder it uses.")
    db = settings.database_path()
    todo = check_database(db)
    if todo:
        raise StartupRefused(f"refusing to start: {db} has {len(todo)} pending migration(s) "
                             f"({', '.join(todo)}). Back it up, then run python -m readaloud.apps.cli.migrate "
                             f"--db {db} --dry-run, then without --dry-run.")
