"""Read-only smoke test of the repositories on the migrated dev copy, if one exists
(``dev-data/work/run_a.db``, made by the step 4 runs; gitignored)."""

import sqlite3
from pathlib import Path

import pytest

from readaloud.adapters.persistence.sqlite import SqliteStore

DB = Path(__file__).resolve().parents[3] / "dev-data" / "work" / "run_a.db"
pytestmark = pytest.mark.skipif(not DB.exists(), reason="no migrated dev copy")


def test_repositories_read_the_migrated_real_data():
    con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    owner = con.execute("SELECT value FROM compat_settings WHERE key = 'tags_owner'").fetchone()[0]
    con.close()
    store = SqliteStore(DB)
    with store.session() as s:
        works = s.works.list_works()
        assert len(works) == 122
        biggest = max(works, key=lambda w: len(s.works.sections(w.id)))
        secs = s.works.sections(biggest.id)
        assert [x.ordinal for x in secs] == list(range(1, len(secs) + 1))
        facts = s.works.section_facts(work_id=biggest.id)
        assert len(facts) == len(secs)
        assert len(s.library.listened(owner)) == 14681
        assert len(s.library.all_progress(owner)) == 116
        s.con.execute("ROLLBACK")   # read only: never commit to the dev copy
        s.con.execute("BEGIN")
