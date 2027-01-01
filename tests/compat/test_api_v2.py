"""Contract tests for /api/v2 on the migrated characterization fixture: the shapes the OpenAPI
docs promise, agreement with the compat API on the same data (counts, statuses, queue order),
per-user libraries, soft removal, progress, and login refusal."""

import json

import pytest
from fastapi.testclient import TestClient

from readaloud.adapters.identity.tailscale import TailscaleIdentity
from readaloud.apps.server.compat_app import create_app
from readaloud.apps.server.routes.v2 import UNFINISHED
from readaloud.base.vocab import WorkKind
from readaloud.base.clock import FakeClock

from .test_worker_end_to_end import _server

PORT = {"Tailscale-User-Login": "port@example.com"}
ALAN = {"Tailscale-User-Login": "alan@example.com"}
V2_PATHS = ["/api/v2", "/api/v2/works", "/api/v2/works/{work_id}", "/api/v2/works/{work_id}/sections",
            "/api/v2/sections/{section_id}", "/api/v2/sections/{section_id}/render",
            "/api/v2/sections/{section_id}/audio", "/api/v2/sections/{section_id}/alignment", "/api/v2/sections/{section_id}/text", "/api/v2/library",
            "/api/v2/library/{work_id}", "/api/v2/library/{work_id}/progress", "/api/v2/queue",
            "/api/v2/worker", "/api/v2/sources"]


@pytest.fixture
def api(tmp_path):
    deps, data = _server(tmp_path)
    with TestClient(create_app(deps, run_startup_hook=False, pwa_dir=tmp_path / "none", run_acquire_pool=False)) as c:
        c.deps = deps
        yield c


def test_index_lists_resources_and_what_is_unfinished(api):
    r = api.get("/api/v2", headers=PORT).json()
    assert r["user"] == "port@example.com" and r["unfinished"] == UNFINISHED
    assert r["resources"]["works"] == "/api/v2/works"


def test_openapi_documents_every_v2_route_with_its_models(api):
    spec = api.get("/openapi.json").json()
    assert set(V2_PATHS) <= set(spec["paths"])
    for name in ("WorkSummary", "WorkDetail", "SectionPage", "SectionDetail", "RenderOut", "LibraryEntryOut",
                 "ProgressIn", "ProgressOut", "QueueItemOut"):
        assert name in spec["components"]["schemas"], name
    assert spec["paths"]["/api/v2/library/{work_id}"]["delete"]["summary"]


def test_works_agree_with_the_compat_novel_list(api):
    works = api.get("/api/v2/works", headers=PORT).json()
    novels = {n["id"]: n for n in api.get("/api/novels", headers=PORT).json()}
    assert {w["id"] for w in works} == set(novels)
    for w in works:
        assert w["sections"] == novels[w["id"]]["total_chapters"], w["title"]
        assert w["sections"] == sum(w["status_counts"].values())
    one = api.get(f"/api/v2/works/{works[0]['id']}", headers=PORT).json()
    assert one["sources"] and {"source", "url"} <= set(one["sources"][0])
    for w in works:             # the address as it was added, as the old app's title link had it
        source = api.get(f"/api/v2/works/{w['id']}", headers=PORT).json()["sources"][0]
        assert source["page_url"] == novels[w["id"]]["source_url"]
    assert api.get("/api/v2/works/nope", headers=PORT).status_code == 404


def test_sections_page_with_stage_states_matches_compat_chapters(api):
    work = max(api.get("/api/v2/works", headers=PORT).json(), key=lambda w: w["sections"])
    page = api.get(f"/api/v2/works/{work['id']}/sections?limit=1000", headers=PORT).json()
    assert page["total"] == work["sections"] == len(page["sections"])
    chapters = {c["chapter_number"]: c for c in api.get(f"/api/novels/{work['id']}/chapters", headers=PORT).json()}
    for sec in page["sections"]:
        assert sec["status"] == chapters[sec["number"]]["status"], sec["number"]
        if sec["status"] != "pending":
            assert sec["stages"]["acquire"]["state"] == "done"
    ordinals = [x["ordinal"] for x in page["sections"]]
    assert ordinals == sorted(ordinals)
    two = api.get(f"/api/v2/works/{work['id']}/sections?offset=1&limit=2", headers=PORT).json()
    assert [x["id"] for x in two["sections"]] == [x["id"] for x in page["sections"][1:3]]


def test_section_detail_render_and_audio(api):
    works = api.get("/api/v2/works", headers=PORT).json()
    with_audio = next(w for w in works if w["status_counts"].get("audio_ready"))
    secs = api.get(f"/api/v2/works/{with_audio['id']}/sections?limit=1000", headers=PORT).json()["sections"]
    sec = next(x for x in secs if x["status"] == "audio_ready")
    detail = api.get(f"/api/v2/sections/{sec['id']}", headers=PORT).json()
    assert detail["id"] == sec["id"] and isinstance(detail["active_jobs"], list)
    render = api.get(f"/api/v2/sections/{sec['id']}/render", headers=PORT).json()
    assert render["preset_hash"] and render["alignment"] in ("full", "none")
    audio = api.get(render["audio_url"], headers=PORT)
    assert audio.status_code in (200, 404)        # legacy fixture audio may be absent from storage
    if audio.status_code == 200:
        assert audio.headers["content-type"] == "audio/mpeg"
    pending = next((x for x in secs if x["render"] is None), None)
    if pending:
        assert api.get(f"/api/v2/sections/{pending['id']}/render", headers=PORT).status_code == 404
    assert api.get("/api/v2/sections/nope", headers=PORT).status_code == 404


def test_library_add_remove_restore_is_per_user_and_keeps_progress(api):
    works = api.get("/api/v2/works", headers=PORT).json()
    wid = works[0]["id"]
    first = api.get(f"/api/v2/works/{wid}/sections?limit=2", headers=PORT).json()["sections"]
    r = api.put(f"/api/v2/library/{wid}", headers=ALAN)
    assert r.status_code == 200 and r.json()["work_id"] == wid
    assert api.put(f"/api/v2/library/{wid}", headers=ALAN).status_code == 200          # idempotent
    saved = api.put(f"/api/v2/library/{wid}/progress", headers=ALAN,
                    json={"section_id": first[0]["id"], "position_s": 42.5, "speed": 1.5}).json()
    assert saved["position_s"] == 42.5 and saved["speed"] == 1.5 and saved["number"] == first[0]["number"]
    again = api.put(f"/api/v2/library/{wid}/progress", headers=ALAN,
                    json={"section_id": first[-1]["id"], "position_s": 3}).json()
    assert again["speed"] == 1.5                                                         # omitted: kept
    assert wid in [e["work_id"] for e in api.get("/api/v2/library", headers=ALAN).json()]
    port_lib = [e["work_id"] for e in api.get("/api/v2/library", headers=PORT).json()]
    other = api.get("/api/v2/library/" + wid + "/progress", headers=PORT)
    assert wid not in port_lib or other.json() is None or other.json()["position_s"] != 3   # Alan's progress is his
    assert api.delete(f"/api/v2/library/{wid}", headers=ALAN).status_code == 204
    assert wid not in [e["work_id"] for e in api.get("/api/v2/library", headers=ALAN).json()]
    assert api.delete(f"/api/v2/library/{wid}", headers=ALAN).status_code == 404
    assert api.get(f"/api/v2/library/{wid}/progress", headers=ALAN).status_code == 404
    back = api.put(f"/api/v2/library/{wid}", headers=ALAN).json()
    assert back["progress"]["position_s"] == 3 and back["progress"]["speed"] == 1.5     # nothing was lost
    with api.deps.store.session() as s:
        assert s.works.get_work(wid) is not None                                         # the work is untouched


def test_a_shelf_entry_draws_the_book_and_a_work_brings_its_entry(api):
    wid = api.get("/api/v2/works", headers=PORT).json()[0]["id"]
    api.put(f"/api/v2/library/{wid}", headers=ALAN)
    entry = next(e for e in api.get("/api/v2/library", headers=ALAN).json() if e["work_id"] == wid)
    work = api.get(f"/api/v2/works/{wid}", headers=ALAN).json()
    assert work["entry"] == entry
    same = ("title", "original_title", "source_lang", "acquire_state", "visibility", "sections", "status_counts")
    assert [entry[k] for k in same] == [work[k] for k in same]
    api.delete(f"/api/v2/library/{wid}", headers=ALAN)
    assert api.get(f"/api/v2/works/{wid}", headers=ALAN).json()["entry"] is None


def test_section_pages_add_up_to_the_book(api):
    wid = max(api.get("/api/v2/works", headers=PORT).json(), key=lambda w: w["sections"])["id"]
    whole = api.get(f"/api/v2/works/{wid}/sections?limit=1000", headers=PORT).json()
    pages = [api.get(f"/api/v2/works/{wid}/sections?limit=7&offset={o}", headers=PORT).json()
             for o in range(0, whole["total"] + 7, 7)]
    assert [x for p in pages for x in p["sections"]] == whole["sections"]
    assert {p["total"] for p in pages} == {len(whole["sections"])}


def test_tags_are_each_users_own_and_cleaned(api):
    wid = api.get("/api/v2/works", headers=PORT).json()[0]["id"]
    for who in (PORT, ALAN):
        api.put(f"/api/v2/library/{wid}", headers=who)
    before = next(e for e in api.get("/api/v2/library", headers=PORT).json() if e["work_id"] == wid)["tags"]
    r = api.put(f"/api/v2/library/{wid}/tags", headers=ALAN, json={"tags": ["  Slow   Burn ", "slow burn", "", "xianxia"]})
    assert r.status_code == 200 and sorted(r.json()["tags"]) == ["slow burn", "xianxia"]
    after = next(e for e in api.get("/api/v2/library", headers=PORT).json() if e["work_id"] == wid)["tags"]
    assert after == before
    assert api.put(f"/api/v2/library/{wid}/tags", headers=ALAN, json={"tags": ["x" * 41]}).status_code == 400
    api.delete(f"/api/v2/library/{wid}", headers=ALAN)
    assert api.put(f"/api/v2/library/{wid}/tags", headers=ALAN, json={"tags": []}).status_code == 404


def test_listened_through_marks_the_start_of_a_work_for_one_user(api):
    work = max(api.get("/api/v2/works", headers=PORT).json(), key=lambda w: w["sections"])
    wid, url = work["id"], f"/api/v2/library/{work['id']}/listened-through"
    secs = api.get(f"/api/v2/works/{wid}/sections?limit=5", headers=PORT).json()["sections"]
    ports = api.get("/api/me", headers=PORT).json()["listened"].get(wid)
    api.put(f"/api/me/listened/{wid}/{secs[1]['number']}", headers=ALAN)
    assert api.post(url, headers=ALAN, json={"ordinal": secs[3]["ordinal"]}).json() == {"marked": 3}
    assert api.post(url, headers=ALAN, json={"ordinal": secs[3]["ordinal"]}).json() == {"marked": 0}
    assert api.get("/api/me", headers=ALAN).json()["listened"][wid] == [x["number"] for x in secs[:4]]
    assert api.get("/api/me", headers=PORT).json()["listened"].get(wid) == ports
    assert api.post(url, headers=ALAN, json={"ordinal": 0}).status_code == 422
    assert api.post("/api/v2/library/nope/listened-through", headers=ALAN, json={"ordinal": 1}).status_code == 404


def test_progress_rejects_a_section_of_another_work_and_unknown_works(api):
    works = api.get("/api/v2/works", headers=PORT).json()
    a, b = works[0]["id"], works[1]["id"]
    sec_b = api.get(f"/api/v2/works/{b}/sections?limit=1", headers=PORT).json()["sections"][0]["id"]
    api.put(f"/api/v2/library/{a}", headers=ALAN)
    r = api.put(f"/api/v2/library/{a}/progress", headers=ALAN, json={"section_id": sec_b, "position_s": 1})
    assert r.status_code == 400
    assert api.put(f"/api/v2/library/{a}/progress", headers=ALAN,
                   json={"section_id": sec_b, "position_s": -1}).status_code == 422
    assert api.put("/api/v2/library/nope", headers=ALAN).status_code == 404


def test_queue_matches_the_compat_queue_order(api):
    v2 = api.get("/api/v2/queue", headers=PORT).json()
    old = api.get("/api/queue", headers=PORT).json()
    assert [q["work_id"] for q in v2] == [q["novel_id"] for q in old]
    assert [q["position"] for q in v2] == [q["queue_position"] for q in old]


def test_queue_items_carry_what_a_cover_needs(api):
    works = {w["id"]: w for w in api.get("/api/v2/works", headers=PORT).json()}
    queue = api.get("/api/v2/queue", headers=PORT).json()
    assert queue
    for q in queue:
        assert (q["original_title"], q["source_lang"]) == tuple(works[q["work_id"]][k] for k in ("original_title", "source_lang"))


def test_worker_goes_offline_when_its_reports_stop(api):
    clock = api.deps.clock = FakeClock()

    def report(worker_id="pc", **status):
        body = {"contract": "v1", "worker_id": worker_id, **status}
        assert api.post("/internal/v1/control", json=body).status_code == 200

    def state():
        return api.get("/api/v2/worker", headers=PORT).json()

    assert state() == {"state": "unknown", "reason": "", "last_seen_s": None}
    report(active_leases=2)
    assert state()["state"] == "working"
    report()
    assert state()["state"] == "idle"
    report(paused=True, reason="manual", active_leases=1)
    assert state() == {"state": "paused", "reason": "manual", "last_seen_s": 0}
    clock.advance(api.deps.worker_offline_after_s)
    assert state()["state"] == "paused"
    clock.advance(1)
    assert state() == {"state": "offline", "reason": "", "last_seen_s": api.deps.worker_offline_after_s + 1}
    report("laptop", active_leases=1)                 # another worker still counts
    assert state()["state"] == "working"


def test_sources_lists_the_configured_sites(api):
    assert api.get("/api/v2/sources", headers=PORT).json() == []
    api.deps.sites, api.deps.site_aliases = ["funs.me", "archiveofourown.org"], {"fun8.us": "funs.me"}
    api.deps.site_kinds = {"archiveofourown.org": WorkKind.AO3}
    assert api.get("/api/v2/sources", headers=PORT).json() == [
        {"site": "funs.me", "aliases": ["fun8.us"], "starts_private": False},
        {"site": "archiveofourown.org", "aliases": [], "starts_private": True}]


def test_text_for_read_along(api):
    works = {w["id"]: w for w in api.get("/api/v2/works", headers=PORT).json()}
    secs = [x for w in works for x in api.get(f"/api/v2/works/{w}/sections?limit=1000", headers=PORT).json()["sections"]]
    ready = [x for x in secs if x["status"] == "audio_ready"]
    answers = {x["id"]: api.get(f"/api/v2/sections/{x['id']}/text", headers=PORT) for x in ready}
    sid, old = next((i, a.json()) for i, a in answers.items() if a.status_code == 200)
    assert old["timed"] is False and old["paragraphs"][0]["sentences"][0]["text"]      # the old app's audio has no times
    pending = next(x for x in secs if x["status"] in ("pending", "scraped"))
    assert api.get(f"/api/v2/sections/{pending['id']}/text", headers=PORT).status_code == 404
    assert api.get("/api/v2/sections/nope/text", headers=PORT).status_code == 404

    sentences = [s for p in old["paragraphs"] for s in p["sentences"]]
    times = [{"block_id": sid, "index": i, "start_s": i, "end_s": i + 1, "chars": len(s["text"])}
             for i, s in enumerate(sentences)]
    with api.deps.store.session() as s:
        key = s.works.latest_render(sid).audio_key
        s.con.execute("UPDATE renders SET alignment = 'full' WHERE section_id = ?", (sid,))
    api.deps.files.write_bytes(key.rsplit(".", 1)[0] + ".align.json", json.dumps({"sentences": times}).encode())
    new = api.get(f"/api/v2/sections/{sid}/text", headers=PORT).json()
    assert new["timed"] and [s["start_s"] for p in new["paragraphs"] for s in p["sentences"]] == list(range(len(sentences)))

    api.put(f"/api/v2/library/{next(iter(works))}", headers=PORT)      # so the server knows this user
    with api.deps.store.session() as s:      # someone else's private book
        s.con.execute("UPDATE works SET visibility = 'private', added_by = 'port@example.com'")
    assert api.get(f"/api/v2/sections/{sid}/text", headers=ALAN).status_code == 404
    assert api.get(f"/api/v2/sections/{sid}/text", headers=PORT).status_code == 200


def test_v2_refuses_requests_without_a_login_in_production(tmp_path):
    deps, _ = _server(tmp_path)
    deps.identity = TailscaleIdentity(require_login=True)
    with TestClient(create_app(deps, run_startup_hook=False, pwa_dir=tmp_path / "none", run_acquire_pool=False)) as c:
        assert c.get("/api/v2/works").status_code == 401
        assert c.get("/api/v2/works", headers=PORT).status_code == 200
