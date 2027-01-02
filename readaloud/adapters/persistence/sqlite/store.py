"""Entry point: ``SqliteStore(path).session()`` gives one connection and one transaction
with every repository on it. Commit on success, roll back on any exception. ``reading()`` is the
same for code that changes nothing: it doesn't wait for the write lock, so a page opens while the
worker's requests are being handled."""

from __future__ import annotations

from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

from .acquire_repo import SqliteAcquireRepository
from .compat_store import CompatStore
from .connection import SqliteTuning, connect
from .library_repo import SqliteLibraryRepository
from .queue_repo import SqliteQueueRepository
from .rules_repo import SqliteRuleRepository
from .voices_repo import SqliteVoiceRepository
from .works_repo import SqliteWorkRepository


class Session:
    def __init__(self, con) -> None:
        self.con = con
        self.works = SqliteWorkRepository(con)
        self.library = SqliteLibraryRepository(con)
        self.rules = SqliteRuleRepository(con)
        self.voices = SqliteVoiceRepository(con)
        self.queue = SqliteQueueRepository(con)
        self.compat = CompatStore(con)
        self.acquire = SqliteAcquireRepository(con)


class SqliteStore:
    def __init__(self, path: Path | str, tuning: SqliteTuning | None = None) -> None:
        self.path = Path(path)
        self.tuning = tuning

    @contextmanager
    def session(self) -> Iterator[Session]:
        con = connect(self.path, self.tuning)
        try:
            # IMMEDIATE: take the write lock up front, so concurrent sessions (worker results,
            # long-polls, the PWA) queue on the 30 s busy timeout instead of failing with
            # "database is locked" when two deferred transactions both try to upgrade.
            con.execute("BEGIN IMMEDIATE")
            try:
                yield Session(con)
            except BaseException:
                con.execute("ROLLBACK")
                raise
            con.execute("COMMIT")
        finally:
            con.close()

    @contextmanager
    def reading(self) -> Iterator[Session]:
        """Sees one consistent state of the database. A write through it raises.
        Keep it short, and read no files in it: while it is open a writer can't commit, and new
        readers wait for that writer."""
        con = connect(self.path, self.tuning)
        try:
            con.execute("PRAGMA query_only = ON")
            con.execute("BEGIN")
            yield Session(con)
        finally:
            con.close()
