"""The ``env`` fixture for the compatibility tests: same interface as the phase 0 one
(tests/characterization/conftest.py), so the phase 0 test functions run unchanged.

How the new app is checked against the old snapshots:
- The fixture is seeded in the old schema (same ``fixture_data``), then migrated with the
  real import (0000-0002). 'local' is kept as its own user so anonymous calls see what they
  saw before.
- "DB changes" are computed on the legacy export (``legacy_view.write_legacy_db``): the new
  tables rebuilt in the old shape, then diffed exactly as phase 0 diffed the old tables.
- Setup SQL the old tests run against old tables (``env.query``) goes through a round trip:
  export to an old-shape file, run the SQL there, re-import with the real migration.
- Snapshots for the bugs phase 1 fixes on purpose live in ``tests/compat/snapshots/`` and
  override the phase 0 golden; every other test must match the phase 0 golden exactly.
  ``COMPAT_REGEN=name1,name2`` rewrites the named overrides (never the phase 0 goldens).
"""

from __future__ import annotations

import asyncio
import difflib
import json
import os
import shutil
import sqlite3
import tempfile
import time
from pathlib import Path

import pytest

from tests.characterization.conftest import BASE_CONFIG_YAML, Api, _fake_preview_pipeline, _natural  # noqa: E402
from tests.characterization import fixture_data
from tests.characterization.snapshot import SNAPSHOT_DIR, Normalizer, diff_db, diff_files, dump_db, dump_files

import app.api.settings  # noqa: E402
from app.config import settings as old_settings  # noqa: E402
from fastapi.testclient import TestClient

from readaloud.adapters.persistence.sqlite import SqliteStore
from readaloud.adapters.persistence.sqlite.connection import connect, split_statements
from readaloud.adapters.persistence.sqlite.legacy_view import OLD_SCHEMA, write_legacy_db
from readaloud.adapters.persistence.sqlite.migrator import migrate
from readaloud.adapters.storage.datadir import DataDirStore
from readaloud.apps.server.compat_app import create_app
from readaloud.apps.server.deps import ServerDeps
from readaloud.base.models import VoicePreset

OVERRIDES = Path(__file__).parent / "snapshots"
# Keep '' and 'local' as their own users: the API can't act as '' and calls without a header
# are 'local', so keeping them reproduces what the old app showed. (Decision 7's merge of both
# into the main listener is what production gets; tests/unit/persistence covers it.)
IMPORT_OPTIONS = {"voice": "af_bella", "speed": 1.0, "tts_engine": "kokoro", "merge_into_owner": [],
                  "skip_orphan_recovery": True}   # round trips re-import rows tests deleted on purpose


def assert_compat_snapshot(name: str, doc: dict) -> None:
    text = json.dumps(doc, indent=2, ensure_ascii=False, sort_keys=False) + "\n"
    override = OVERRIDES / f"{name}.json"
    if name in os.environ.get("COMPAT_REGEN", "").split(","):
        override.write_text(text, encoding="utf-8", newline="\n")
        return
    golden = override if override.exists() else SNAPSHOT_DIR / f"{name}.json"
    expected = golden.read_text(encoding="utf-8")
    if expected != text:
        diff = "".join(difflib.unified_diff(expected.splitlines(True), text.splitlines(True),
                                            fromfile=f"{golden.parent.name}/{name}.json (expected)", tofile="compat", n=2))
        raise AssertionError(f"Compat layer differs from the expected snapshot:\n{diff[:8000]}")


class FlushingApi(Api):
    """Re-imports pending setup SQL before every request."""

    def __init__(self, client, env) -> None:
        super().__init__(client)
        self.env = env

    def call(self, *args, **kwargs):
        self.env.flush()
        return super().call(*args, **kwargs)


class CompatEnv:
    def __init__(self, root: Path, test_name: str) -> None:
        self.root = root
        self.name = test_name
        self.data_dir = root / "data"
        self.db_path = root / "audiobooks.db"
        self.base_dir = root / "base"
        self.queue_wakeups = 0
        self.background: list[dict] = []
        self.extra: dict = {}
        self.api: Api | None = None
        self.client: TestClient | None = None
        self.startup_changes: dict = {}
        self._db_before: dict = {}
        self._files_before: dict = {}
        self._n = 0
        self._pending_old: Path | None = None   # old-shape copy with setup SQL not yet re-imported

    # ---------------- old-shape views of the new database ----------------
    def _tmp(self, stem: str) -> Path:
        self._n += 1
        return self.root / f"{stem}-{self._n}.db"

    def export(self) -> Path:
        out = self._tmp("export")
        con = connect(self.db_path)
        try:
            write_legacy_db(con, out)
        finally:
            con.close()
        return out

    def dump(self) -> dict:
        self.flush()
        return dump_db(self.export())

    def flush(self) -> None:
        """Re-import setup SQL applied since the last request (batched, so intermediate states
        such as two novels briefly at one queue position never pass through the import)."""
        if self._pending_old is not None:
            path, self._pending_old = self._pending_old, None
            self.reimport(path)

    def reimport(self, old_db: Path) -> None:
        fresh = self._tmp("reimport")
        shutil.copy(old_db, fresh)
        migrate(fresh, now=time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime()), options=IMPORT_OPTIONS)
        src, dst = sqlite3.connect(fresh), sqlite3.connect(self.db_path)
        try:
            src.backup(dst)
        finally:
            src.close()
            dst.close()

    def apply_old(self, fn) -> None:
        """Run ``fn(path)`` against an old-shape copy, then import the result back."""
        path = self.export()
        fn(path)
        self.reimport(path)

    def query(self, sql: str, params=()):
        is_read = sql.lstrip().upper().startswith("SELECT")
        path = self._pending_old or self.export()
        con = sqlite3.connect(path)
        try:
            rows = con.execute(sql, params).fetchall()
            con.commit()
        finally:
            con.close()
        if not is_read:
            self._pending_old = path
        return rows

    # ---------------- the phase 0 Env interface ----------------
    def mark_baseline(self) -> None:
        self._db_before = self.dump()   # flushes first
        self._files_before = dump_files(self.data_dir)

    def wait_for(self, predicate, timeout: float = 5.0) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if predicate():
                return
            time.sleep(0.02)
        raise AssertionError("background task did not finish in time")

    def snapshot(self, name: str | None = None) -> None:
        doc = {
            "describes": "CURRENT behavior (quirks included), not a spec",
            "calls": self.api.calls,
            "db_changes": diff_db(self._db_before, self.dump()),
            "file_changes": diff_files(self._files_before, dump_files(self.data_dir)),
            "queue_wakeups": self.queue_wakeups,
            "background_tasks": self.background,
        }
        if self.extra:
            doc["extra"] = self.extra
        normalized = Normalizer().value(doc)
        for table in normalized["db_changes"].values():
            if "added" in table:
                table["added"] = dict(sorted(table["added"].items(), key=lambda kv: _natural(kv[0])))
        assert_compat_snapshot(name or self.name, normalized)


def _old_schema_db(path: Path) -> None:
    con = sqlite3.connect(path)
    for stmt in split_statements(OLD_SCHEMA):
        con.execute(stmt)
    con.commit()
    con.close()


@pytest.fixture
def env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, request: pytest.FixtureRequest):
    e = CompatEnv(tmp_path, request.node.name)
    e.data_dir.mkdir()
    e.base_dir.mkdir()
    (e.base_dir / "config.yaml").write_text(BASE_CONFIG_YAML, encoding="utf-8")
    monkeypatch.setattr(old_settings.tts, "voice", "af_bella")
    monkeypatch.setattr(app.api.settings, "BASE_DIR", e.base_dir)
    monkeypatch.setattr(app.api.settings, "_get_preview_pipeline", _fake_preview_pipeline)

    _old_schema_db(e.db_path)
    fixture_data.seed(e.db_path, e.data_dir)
    migrate(e.db_path, now="2026-12-10 22:00:00",   # the first import lists the files, as the real one will
            options={**IMPORT_OPTIONS, "skip_orphan_recovery": False, "orphan_source_dir": str(e.data_dir / "novels")})

    def wake():
        e.queue_wakeups += 1

    def record(fn_name):
        def stub(*args, **kwargs):
            e.background.append({"task": fn_name, "args": list(args), "kwargs": kwargs})
            return asyncio.sleep(0)
        return stub

    async def check_for_updates(url):
        e.background.append({"task": "check_for_updates", "args": [url]})
        return url.endswith("/5.html")

    def render_preset():
        t = old_settings.tts
        return VoicePreset.single(t.voice, t.engine, t.speed, legacy=True)

    deps = ServerDeps(store=SqliteStore(e.db_path), files=DataDirStore(e.data_dir), render_preset=render_preset,
                      wake=wake, scrape_and_store=record("scrape_and_store"),
                      scrape_additional_chapters=record("scrape_additional_chapters"),
                      check_for_updates=check_for_updates)
    before = e.dump()
    with TestClient(create_app(deps, pwa_dir=tmp_path / "no-pwa"), raise_server_exceptions=False) as client:
        e.startup_changes = diff_db(before, e.dump())
        e.apply_old(fixture_data.seed_after_startup)
        e.client = client
        e.api = FlushingApi(client, e)
        e.mark_baseline()
        yield e
