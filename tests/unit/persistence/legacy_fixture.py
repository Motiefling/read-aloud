"""Build old-schema databases for import tests: the phase 0 characterization fixture, or a
hand-made one. Uses the old schema definition from legacy_view, not the old app."""

from __future__ import annotations

import sqlite3
from pathlib import Path

from readaloud.adapters.persistence.sqlite.connection import split_statements
from readaloud.adapters.persistence.sqlite.legacy_view import OLD_SCHEMA

OPTIONS = {"voice": "af_bella", "speed": 1.0, "tts_engine": "kokoro", "skip_orphan_recovery": True}


def old_db(path: Path) -> sqlite3.Connection:
    con = sqlite3.connect(path)
    for stmt in split_statements(OLD_SCHEMA):
        con.execute(stmt)
    return con


def characterization_db(path: Path, data_dir: Path) -> Path:
    from tests.characterization import fixture_data
    old_db(path).close()
    data_dir.mkdir(parents=True, exist_ok=True)
    fixture_data.seed(path, data_dir)
    return path
