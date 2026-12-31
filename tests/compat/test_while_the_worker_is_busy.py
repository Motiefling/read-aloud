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
def locked(deps, how="IMMEDIATE"):
    """What the database looks like while a worker's request is being handled. EXCLUSIVE: while it is saved,
    which also has to wait for everybody who is reading."""
    con = sqlite3.connect(deps.store.path, isolation_level=None, timeout=0.2)
    con.execute(f"BEGIN {how}")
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


@pytest.mark.parametrize("who", ["a lease", "the read-along text"])
def test_nobody_holds_the_database_while_reading_the_share(server, monkeypatch, who):
    client, deps, *_ = server
    with deps.store.reading() as s:
        section = s.con.execute("SELECT section_id FROM renders LIMIT 1").fetchone()[0]
    read, reads = deps.files.load_doc, []

    def slow_share(*a, **k):
        with locked(deps, "EXCLUSIVE"):              # fails if a session is still open, even one that only reads
            reads.append(True)
        return read(*a, **k)

    monkeypatch.setattr(deps.files, "load_doc", slow_share)
    if who == "a lease":
        assert lease(client, "translate")
    else:
        client.get(f"/api/v2/sections/{section}/text", headers=ALAN)
    assert reads


@pytest.mark.parametrize("text", ["there", "gone"])
def test_a_job_cancelled_while_it_is_leased_does_not_spoil_the_others(server, monkeypatch, text):
    """Cancelled before the texts are read: it isn't sent. Cancelled while an unusable one is read: nothing breaks."""
    from readaloud.core.queue import QueueService
    client, deps, *_ = server
    now, take, read, cancelled = "2026-01-01 00:00:00", QueueService.lease, deps.files.load_doc, []

    def cancel(section_id):
        with deps.store.session() as s:
            s.queue.finish_active(section_id, "cancelled", now)
        cancelled.append(section_id)

    def lease_then_cancel(self, *a):
        grants = take(self, *a)
        self.store.finish_active(grants[0].candidate.section_id, "cancelled", now)
        cancelled.append(grants[0].candidate.section_id)
        return grants

    def cancel_then_nothing(work_id, section_id, *a, **k):
        if cancelled:
            return read(work_id, section_id, *a, **k)
        cancel(section_id)
        return None

    if text == "there":
        monkeypatch.setattr(QueueService, "lease", lease_then_cancel)
    else:
        monkeypatch.setattr(deps.files, "load_doc", cancel_then_nothing)
    got = client.post(f"{V1}/leases", json={"contract": "v1", "worker_id": "w", "pool": "translate", "limit": 3, "wait_s": 0}).json()["leases"]
    assert got and cancelled[0] not in [x["section_id"] for x in got]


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
