"""SQLite persistence: the only code in readaloud that writes SQL. Only the server
constructs it (invariant: only the server writes the database)."""

from .store import Session, SqliteStore

__all__ = ["SqliteStore", "Session"]
