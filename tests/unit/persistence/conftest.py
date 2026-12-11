import pytest

from readaloud.adapters.persistence.sqlite import SqliteStore
from readaloud.adapters.persistence.sqlite.migrator import migrate

from .legacy_fixture import OPTIONS, characterization_db


@pytest.fixture
def store(tmp_path):
    """The phase 0 characterization fixture, migrated ('local' kept as its own user)."""
    db = characterization_db(tmp_path / "fixture.db", tmp_path / "data")
    migrate(db, now="2026-12-10 22:00:00", options={**OPTIONS, "merge_into_owner": [""]})
    return SqliteStore(db)
