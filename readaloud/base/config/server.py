from __future__ import annotations

from pydantic import BaseModel


class ServerSettings(BaseModel):
    host: str = "0.0.0.0"
    port: int = 8800
    data_dir: str = "data"
    database_path: str = "data/audiobooks.db"


class DatabaseSettings(BaseModel):
    """SQLite tuning (decision A). mmap shares the OS page cache across the per-request
    connections; set ``mmap_mb: 0`` if the database file sits on a network drive."""
    cache_mb: int = 256
    mmap_mb: int = 1024
