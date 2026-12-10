"""Fixtures for the characterization tests.

Every test gets a fresh temporary data dir and database (built by the app's own
``init_db()`` and seeded by ``fixture_data``), a started ``TestClient``, and a
recorder that turns what happened into a golden snapshot. Nothing here can reach
a real database: the paths are patched per test and checked before the app starts.

Network and GPU side effects are stubbed and recorded instead of run: Redis queue
wake-ups, background scrapes, update checks, and Kokoro voice previews.
"""

from __future__ import annotations

import asyncio
import hashlib
import os
import re
import sys
import tempfile
import time
from pathlib import Path

import pytest

# If nothing has imported the app yet, point it at a throwaway config so even the
# import-time paths never resolve to a real database.
if "app.config" not in sys.modules:
    _boot = Path(tempfile.mkdtemp(prefix="char-boot-"))
    (_boot / "config.yaml").write_text(
        "server:\n"
        f"  data_dir: {(_boot / 'data').as_posix()}\n"
        f"  database_path: {(_boot / 'data' / 'boot.db').as_posix()}\n"
        "  host: 127.0.0.1\n"
        "tts:\n  voice: af_bella\n",
        encoding="utf-8",
    )
    os.environ["READ_ALOUD_CONFIG"] = str(_boot / "config.yaml")

from fastapi.testclient import TestClient  # noqa: E402

import app.api.chapters  # noqa: E402
import app.api.internal  # noqa: E402
import app.api.jobs  # noqa: E402
import app.api.queue  # noqa: E402
import app.api.settings  # noqa: E402
import app.database  # noqa: E402
import app.pipeline.scraper  # noqa: E402
import app.queue_signal  # noqa: E402
import app.scrape_worker  # noqa: E402
from app.config import settings  # noqa: E402
from app.main import app as fastapi_app  # noqa: E402

from . import fixture_data  # noqa: E402
from .snapshot import Normalizer, assert_snapshot, diff_db, diff_files, dump_db, dump_files  # noqa: E402

IDENTITIES = {
    "anonymous": {},
    "user_a": {"Tailscale-User-Login": fixture_data.USER_A},
    "user_b": {"Tailscale-User-Login": fixture_data.USER_B},
}

BASE_CONFIG_YAML = "server:\n  port: 8800\ntts:\n  voice: af_bella\n  speed: 1.0\n"


class Api:
    """Make requests and record them for the snapshot."""

    def __init__(self, client: TestClient) -> None:
        self.client = client
        self.calls: list[dict] = []

    def call(self, method: str, template: str, who: str = "anonymous", *,
             json=None, params=None, note: str | None = None, **path):
        url = template.format(**path)
        r = self.client.request(method, url, json=json, params=params,
                                headers=IDENTITIES[who])
        entry: dict = {"route": f"{method} {template}", "url": url, "as": who}
        if note:
            entry["note"] = note
        if params:
            entry["params"] = params
        if json is not None:
            entry["request"] = json
        entry["status"] = r.status_code
        ctype = r.headers.get("content-type", "")
        if ctype.startswith("application/json"):
            entry["body"] = r.json()
        else:
            entry["content_type"] = ctype
            for h in ("content-disposition", "accept-ranges"):
                if h in r.headers:
                    entry[h] = r.headers[h]
            entry["bytes"] = len(r.content)
            entry["sha1"] = hashlib.sha1(r.content).hexdigest()[:12]
        self.calls.append(entry)
        return r

    def each_identity(self, method: str, template: str, **kw) -> None:
        for who in IDENTITIES:
            self.call(method, template, who, **kw)


class Env:
    def __init__(self, root: Path, test_name: str) -> None:
        self.root = root
        self.name = test_name
        self.data_dir = root / "data"
        self.db_path = self.data_dir / "audiobooks.db"
        self.base_dir = root / "base"
        self.queue_wakeups = 0
        self.background: list[dict] = []
        self.extra: dict = {}
        self.api: Api | None = None
        self.client: TestClient | None = None
        self._db_before: dict = {}
        self._files_before: dict = {}

    def mark_baseline(self) -> None:
        self._db_before = dump_db(self.db_path)
        self._files_before = dump_files(self.data_dir)

    def wait_for(self, predicate, timeout: float = 5.0) -> None:
        """Wait for a server-side background task to finish."""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if predicate():
                return
            time.sleep(0.02)
        raise AssertionError("background task did not finish in time")

    def query(self, sql: str, params=()):
        import sqlite3
        con = sqlite3.connect(self.db_path)
        try:
            rows = con.execute(sql, params).fetchall()
            con.commit()
            return rows
        finally:
            con.close()

    def snapshot(self, name: str | None = None) -> None:
        doc = {
            "describes": "CURRENT behavior (quirks included), not a spec",
            "calls": self.api.calls,
            "db_changes": diff_db(self._db_before, dump_db(self.db_path)),
            "file_changes": diff_files(self._files_before, dump_files(self.data_dir)),
            "queue_wakeups": self.queue_wakeups,
            "background_tasks": self.background,
        }
        if self.extra:
            doc["extra"] = self.extra
        normalized = Normalizer().value(doc)
        for table in normalized["db_changes"].values():
            if "added" in table:  # order by normalized key, so ties don't depend on raw UUIDs
                table["added"] = dict(sorted(table["added"].items(), key=lambda kv: _natural(kv[0])))
        assert_snapshot(name or self.name, normalized)


def _natural(key: str) -> list:
    return [int(t) if t.isdigit() else t for t in re.split(r"(\d+)", key)]


class _FakeResult:
    def __init__(self, audio) -> None:
        self.audio = audio


def _fake_preview_pipeline(voice_id: str):
    import torch

    def run(text, voice, speed):
        yield _FakeResult(torch.linspace(-0.5, 0.5, 2400))
        yield _FakeResult(torch.zeros(1200))

    return run


@pytest.fixture
def env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, request: pytest.FixtureRequest):
    e = Env(tmp_path, request.node.name)
    e.data_dir.mkdir()
    e.base_dir.mkdir()
    (e.base_dir / "config.yaml").write_text(BASE_CONFIG_YAML, encoding="utf-8")

    # Paths: per-test data dir and database, whatever config was loaded at import.
    monkeypatch.setattr(app.database, "DATABASE_PATH", e.db_path)
    monkeypatch.setattr(app.scrape_worker, "DATABASE_PATH", str(e.db_path))
    monkeypatch.setattr(settings.server, "data_dir", str(e.data_dir))
    monkeypatch.setattr(settings.server, "database_path", str(e.db_path))
    monkeypatch.setattr(settings.tts, "voice", "af_bella")
    monkeypatch.setattr(app.api.settings, "BASE_DIR", e.base_dir)
    monkeypatch.setattr(app.api.settings, "_get_preview_pipeline", _fake_preview_pipeline)
    assert Path(app.database.DATABASE_PATH).is_relative_to(tmp_path)

    def wake():
        e.queue_wakeups += 1

    for mod in (app.queue_signal, app.api.chapters, app.api.jobs, app.api.queue, app.api.internal):
        monkeypatch.setattr(mod, "notify_queue_changed", wake)

    def record(fn_name):
        def stub(*args, **kwargs):
            e.background.append({"task": fn_name, "args": list(args), "kwargs": kwargs})
            return asyncio.sleep(0)
        return stub

    monkeypatch.setattr(app.scrape_worker, "scrape_and_store", record("scrape_and_store"))
    monkeypatch.setattr(app.scrape_worker, "scrape_additional_chapters",
                        record("scrape_additional_chapters"))

    async def check_for_updates(url):
        e.background.append({"task": "check_for_updates", "args": [url]})
        return url.endswith("/5.html")  # novel-short's last chapter "has updates"

    monkeypatch.setattr(app.pipeline.scraper, "check_for_updates", check_for_updates)

    asyncio.run(app.database.init_db())
    fixture_data.seed(e.db_path, e.data_dir)
    e.extra_startup_before = dump_db(e.db_path)

    with TestClient(fastapi_app, raise_server_exceptions=False) as client:
        e.startup_changes = diff_db(e.extra_startup_before, dump_db(e.db_path))
        fixture_data.seed_after_startup(e.db_path)
        e.client = client
        e.api = Api(client)
        e.mark_baseline()
        yield e
