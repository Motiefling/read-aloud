"""Port's answer 4 (phase 2b part 1b): playing a work, or marking a chapter listened, puts it back
on the user's shelf. A hidden entry (removed through /api/v2, migration 0007) is unhidden with
its listened marks kept; a missing one is created. Through the compat routes and /api/v2."""

import pytest
from fastapi.testclient import TestClient

from readaloud.apps.server.compat_app import create_app

from .test_worker_end_to_end import _server

ALAN = {"Tailscale-User-Login": "alan@example.com"}
NEW = {"Tailscale-User-Login": "new@example.com"}


@pytest.fixture
def api(tmp_path):
    deps, _ = _server(tmp_path)
    with TestClient(create_app(deps, run_startup_hook=False, pwa_dir=tmp_path / "none", run_acquire_pool=False)) as c:
        yield c


def _work(api):
    w = max(api.get("/api/v2/works", headers=ALAN).json(), key=lambda w: w["sections"])
    secs = api.get(f"/api/v2/works/{w['id']}/sections?limit=3", headers=ALAN).json()["sections"]
    return w["id"], secs


def _shelf(api, headers):
    return {e["work_id"]: e for e in api.get("/api/v2/library", headers=headers).json()}


def _hidden_with_a_mark(api):
    wid, secs = _work(api)
    api.put(f"/api/v2/library/{wid}", headers=ALAN)
    assert api.put(f"/api/me/listened/{wid}/{secs[0]['number']}", headers=ALAN).status_code == 200
    assert api.delete(f"/api/v2/library/{wid}", headers=ALAN).status_code == 204
    assert wid not in _shelf(api, ALAN)
    return wid, secs


def _listened(api, headers, wid):
    me = api.get("/api/me", headers=headers).json()
    marks = me.get("listened") or me.get("listened_chapters") or {}
    if isinstance(marks, dict):
        return marks.get(wid, [])
    return [m for m in marks if m.get("novel_id") == wid]


def test_compat_playback_brings_back_a_hidden_entry_with_its_marks(api):
    wid, secs = _hidden_with_a_mark(api)
    r = api.put(f"/api/novels/{wid}/playback", headers=ALAN,
                json={"chapter_number": secs[1]["number"], "position_seconds": 12.5, "playback_speed": 1.5})
    assert r.status_code == 200
    shelf = _shelf(api, ALAN)
    assert wid in shelf and shelf[wid]["progress"]["position_s"] == 12.5
    assert _listened(api, ALAN, wid)                                    # the old mark is still there


def test_compat_mark_listened_brings_back_a_hidden_entry(api):
    wid, secs = _hidden_with_a_mark(api)
    assert api.put(f"/api/me/listened/{wid}/{secs[2]['number']}", headers=ALAN).status_code == 200
    assert wid in _shelf(api, ALAN)


def test_v2_progress_brings_back_a_hidden_entry(api):
    wid, secs = _hidden_with_a_mark(api)
    r = api.put(f"/api/v2/library/{wid}/progress", headers=ALAN, json={"section_id": secs[1]["id"], "position_s": 7})
    assert r.status_code == 200
    assert wid in _shelf(api, ALAN) and _listened(api, ALAN, wid)


def test_playing_a_work_not_on_the_shelf_creates_the_entry(api):
    wid, secs = _work(api)
    assert wid not in _shelf(api, NEW)
    api.put(f"/api/novels/{wid}/playback", headers=NEW,
            json={"chapter_number": secs[0]["number"], "position_seconds": 3, "playback_speed": 2.0})
    assert wid in _shelf(api, NEW)
    other, osecs = [(w["id"], None) for w in api.get("/api/v2/works", headers=NEW).json() if w["id"] != wid][0]
    osec = api.get(f"/api/v2/works/{other}/sections?limit=1", headers=NEW).json()["sections"][0]
    r = api.put(f"/api/v2/library/{other}/progress", headers=NEW, json={"section_id": osec["id"], "position_s": 1})
    assert r.status_code == 200 and other in _shelf(api, NEW)
