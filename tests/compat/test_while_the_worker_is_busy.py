"""Someone using the app doesn't wait for the worker (PERF_LOG 2026-12-31): reading needs no lock, and
what does wait for the lock waits in a thread, not in the loop that answers everybody."""

import sqlite3
import threading
import time
from contextlib import contextmanager

import pytest

from .test_internal_v1 import V1, lease, server  # noqa: F401  (fixture)

ALAN = {"Tailscale-User-Login": "alan@example.com"}


@contextmanager
def locked(deps):
    """What the database looks like while a worker's request is being handled."""
    con = sqlite3.connect(deps.store.path, isolation_level=None)
    con.execute("BEGIN IMMEDIATE")
    try:
        yield
    finally:
        con.execute("ROLLBACK")
        con.close()


def test_pages_open_while_the_database_is_locked(server):
    client, deps, *_ = server
    work = client.get("/api/v2/works", headers=ALAN).json()[0]["id"]
    with locked(deps):
        start = time.monotonic()
        for path in ("/api/me", "/api/v2/library", "/api/v2/catalog", "/api/v2/queue", f"/api/v2/works/{work}",
                     f"/api/v2/works/{work}/sections", "/api/novels", "/api/queue"):
            assert client.get(path, headers=ALAN).status_code == 200
        assert time.monotonic() - start < 5


@pytest.mark.parametrize("path, body", [("heartbeat", {"worker_id": "w"}), ("results", {
    "type": "failure", "kind": "retryable", "message": "x"})])
def test_a_waiting_worker_request_does_not_stop_the_others(server, path, body):
    client, deps, *_ = server
    lease_id = lease(client, "translate")[0]["lease_id"]
    ids = {"lease_ids": [lease_id]} if path == "heartbeat" else {"lease_id": lease_id}
    answers = []
    with locked(deps):
        waiting = threading.Thread(target=lambda: answers.append(
            client.post(f"{V1}/{path}", json={"contract": "v1", **body, **ids})))
        waiting.start()
        time.sleep(0.3)
        start = time.monotonic()
        assert client.get("/api/me", headers=ALAN).status_code == 200
        assert time.monotonic() - start < 2 and not answers
    waiting.join(30)
    assert answers[0].json()["accepted"]


def test_a_worker_with_nothing_to_do_never_locks_the_database(server):
    client, deps, *_ = server
    with deps.store.session() as s:
        for e in s.queue.entries():
            s.queue.set_paused(e.work_id, True, "2026-01-01 00:00:00")
    with locked(deps):
        start = time.monotonic()
        assert lease(client, "translate") == []
        assert time.monotonic() - start < 2


def test_the_database_is_free_while_a_lease_reads_the_share(server, monkeypatch):
    client, deps, *_ = server
    read, held = deps.files.load_doc, []

    def slow_share(*a, **k):
        with locked(deps):              # fails at once if the lease still held it
            held.append(True)
        return read(*a, **k)

    monkeypatch.setattr(deps.files, "load_doc", slow_share)
    assert lease(client, "translate") and held


def test_a_lease_that_cannot_read_the_share_costs_no_attempt(server, monkeypatch):
    client, deps, *_ = server

    def gone(*a, **k):
        raise OSError("share down")

    with monkeypatch.context() as m:
        m.setattr(deps.files, "load_doc", gone)
        with pytest.raises(OSError):
            lease(client, "translate")
    job = lease(client, "translate")[0]["job_id"]
    with deps.store.reading() as s:
        assert s.queue.job(job).attempts == 0


def test_a_reading_session_cannot_write(server):
    _, deps, *_ = server
    with pytest.raises(sqlite3.OperationalError), deps.store.reading() as s:
        s.library.ensure_user("x", "2026-01-01")
