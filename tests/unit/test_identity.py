"""Decision D: production refuses /api calls without a Tailscale login; dev falls back to 'local'."""

from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from readaloud.adapters.identity.tailscale import TailscaleIdentity
from readaloud.adapters.persistence.sqlite import SqliteStore
from readaloud.adapters.persistence.sqlite.migrator import migrate
from readaloud.adapters.storage.datadir import DataDirStore
from readaloud.apps.server.compat_app import create_app
from readaloud.apps.server.deps import ServerDeps
from readaloud.base.config import Settings
from readaloud.base.models import VoicePreset
from readaloud.core.ports.identity import LoginRequired


def test_adapter_modes():
    prod, dev = TailscaleIdentity(require_login=True), TailscaleIdentity(require_login=False)
    assert prod.user_for({"Tailscale-User-Login": " Alan@Example.com "}) == "alan@example.com"
    assert dev.user_for({}) == "local"
    with pytest.raises(LoginRequired):
        prod.user_for({})
    with pytest.raises(LoginRequired):
        prod.user_for({"Tailscale-User-Login": "   "})


def test_production_config_requires_login_by_default():
    assert Settings().server.require_login is True


def _client(tmp_path, require_login: bool) -> TestClient:
    db = tmp_path / "a.db"
    migrate(db, now="2026-12-10 22:00:00")
    deps = ServerDeps(store=SqliteStore(db), files=DataDirStore(tmp_path), identity=TailscaleIdentity(require_login=require_login),
                      render_preset=lambda: VoicePreset.single("af_bella", "kokoro", 1.0, legacy=True))
    (tmp_path / "pwa").mkdir()
    (tmp_path / "pwa" / "index.html").write_text("<html></html>")
    return TestClient(create_app(deps, run_startup_hook=False, pwa_dir=tmp_path / "pwa"))


def test_api_refuses_anonymous_callers_in_production(tmp_path):
    with _client(tmp_path, require_login=True) as c:
        for url in ("/api/novels", "/api/me", "/api/queue"):
            r = c.get(url)
            assert r.status_code == 401, url
            assert "Tailscale" in r.json()["detail"]
        assert c.get("/api/me", headers={"Tailscale-User-Login": "alan@example.com"}).status_code == 200
        assert c.get("/").status_code == 200                     # the PWA's files are not user requests
        assert c.post("/internal/v1/leases", json={}).status_code != 401   # the worker is a machine


def test_dev_config_acts_as_local(tmp_path):
    with _client(tmp_path, require_login=False) as c:
        assert c.get("/api/me").status_code == 200
