from __future__ import annotations

from pydantic import BaseModel


class ServerSettings(BaseModel):
    host: str = "0.0.0.0"
    port: int = 8800
    data_dir: str = "data"
    database_path: str = "data/audiobooks.db"
