"""Entry point: ``SqliteStore(path).session()`` gives one connection and one transaction
with every repository on it. Commit on success, roll back on any exception."""

from __future__ import annotations

from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

from .compat_store import CompatStore
from .connection import SqliteTuning, connect
from .library_repo import SqliteLibraryRepository
from .queue_repo import SqliteQueueRepository
from .rules_repo import SqliteRuleRepository
from .works_repo import SqliteWorkRepository


class Session:
    def __init__(self, con) -> None:
        self.con = con
        self.works = SqliteWorkRepository(con)
        self.library = SqliteLibraryRepository(con)
        self.rules = SqliteRuleRepository(con)
        self.queue = SqliteQueueRepository(con)
        self.compat = CompatStore(con)


class SqliteStore:
    def __init__(self, path: Path | str, tuning: SqliteTuning | None = None) -> None:
        self.path = Path(path)
        self.tuning = tuning

    @contextmanager
    def session(self) -> Iterator[Session]:
        con = connect(self.path, self.tuning)
        try:
            con.execute("BEGIN")
            try:
                yield Session(con)
            except BaseException:
                con.execute("ROLLBACK")
                raise
            con.execute("COMMIT")
        finally:
            con.close()
