"""D13: every /internal request carries the worker token. No token or a wrong one -> 401; the
right one works; the worker sends it on every call (long-poll included); /api is unaffected;
production refuses to start without a proper token."""

import pytest
from fastapi.testclient import TestClient

from readaloud.apps.server.compat_app import create_app
from readaloud.apps.server.startup_checks import StartupRefused, run_startup_checks
from readaloud.apps.worker.source_http import HttpWorkSource
from readaloud.base.config import Settings
from readaloud.contracts.v1 import WorkerCapabilities, WorkerStatus, auth_headers, token_matches

from .test_worker_end_to_end import _server

TOKEN = "test-worker-token-0123456789"
LEASE = {"contract": "v1", "worker_id": "w", "pool": "translate", "limit": 1, "wait_s": 0}


@pytest.fixture
def api(tmp_path):
    deps, _ = _server(tmp_path)
    deps.internal_token = TOKEN
    with TestClient(create_app(deps, run_startup_hook=False, pwa_dir=tmp_path / "none", run_acquire_pool=False)) as c:
        yield c


def test_token_helpers():
    assert auth_headers(None) == {} and auth_headers("") == {}
    assert auth_headers("abc") == {"Authorization": "Bearer abc"}
    assert token_matches("Bearer abc", "abc")
    assert not token_matches("Bearer abd", "abc") and not token_matches("abc", "abc") and not token_matches(None, "abc")


@pytest.mark.parametrize("headers", [{}, {"Authorization": "Bearer wrong"}, {"Authorization": TOKEN},
                                     {"Authorization": "Basic " + TOKEN}])
def test_internal_refuses_missing_or_wrong_token(api, headers):
    assert api.post("/internal/v1/leases", json=LEASE, headers=headers).status_code == 401
    assert api.get("/internal/v1/control", headers=headers).status_code == 401
    assert api.get("/internal/novels/novel-long/chapters", headers=headers).status_code == 401   # old /internal too


def test_right_token_works_and_api_is_unaffected(api):
    h = auth_headers(TOKEN)
    assert api.post("/internal/v1/leases", json=LEASE, headers=h).status_code == 200
    assert api.get("/internal/v1/control", headers=h).status_code == 200
    assert api.get("/api/queue").status_code == 200                       # users don't need the token


class Recording:
    """Wraps the test client and records the headers of every request the worker makes."""

    def __init__(self, client):
        self.client, self.seen = client, []

    def post(self, url, **kw):
        self.seen.append((url.rsplit("/", 1)[-1], dict(kw.get("headers") or {})))
        return self.client.post(url, **{k: v for k, v in kw.items() if k != "timeout"})

    def put(self, url, **kw):
        self.seen.append((url.rsplit("/", 1)[-1], dict(kw.get("headers") or {})))
        return self.client.put(url, **{k: v for k, v in kw.items() if k != "timeout"})


def test_worker_sends_the_token_on_every_call(api):
    rec = Recording(api)
    src = HttpWorkSource("", "w", client=rec, token=TOKEN)
    leases = src.lease("translate", 1, 1, WorkerCapabilities())          # a long poll (1 s)
    src.heartbeat([l.lease_id for l in leases])
    src.report(WorkerStatus(worker_id="w", paused=False, engine_state="stopped"))
    src.set_gaming("auto")
    assert {name for name, _ in rec.seen} == {"leases", "heartbeat", "control", "gaming"}
    assert all(h == {"Authorization": "Bearer " + TOKEN} for _, h in rec.seen)
    bad = HttpWorkSource("", "w", client=api, token="not-the-token")
    with pytest.raises(Exception, match="401"):
        bad.lease("translate", 1, 0, WorkerCapabilities())


def test_gaming_command_sends_the_token(monkeypatch, tmp_path):
    from readaloud.apps.cli import gaming
    seen = []

    class Resp:
        def raise_for_status(self):
            pass

        def json(self):
            return {"gaming": "auto", "workers": []}

    monkeypatch.setattr(gaming.httpx, "get", lambda url, **kw: seen.append(kw["headers"]) or Resp())
    monkeypatch.setattr(gaming.httpx, "put", lambda url, **kw: seen.append(kw["headers"]) or Resp())
    cfg = tmp_path / "c.yaml"
    cfg.write_text(f"internal_api:\n  base_url: http://127.0.0.1:9\n  token: {TOKEN}\n", encoding="utf-8")
    assert gaming.main(["status", "--config", str(cfg)]) == 0
    assert gaming.main(["on", "--config", str(cfg)]) == 0
    assert seen == [{"Authorization": "Bearer " + TOKEN}] * 2


@pytest.mark.parametrize("token, refused", [(None, "not set"), ("", "not set"), ("<generate-a-token>", "placeholder"),
                                            ("short", "placeholder or shorter")])
def test_production_refuses_to_start_without_a_proper_token(tmp_path, token, refused):
    s = Settings.model_validate({"server": {"database_path": str(tmp_path / "a.db"), "data_dir": str(tmp_path),
                                            "require_login": True}, "internal_api": {"token": token}})
    with pytest.raises(StartupRefused, match=refused):
        run_startup_checks(s)
