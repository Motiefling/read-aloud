"""/internal/v1 end to end through the server app, on the migrated characterization fixture,
with a fake clock (step 8). Not connected to a real worker."""

import sqlite3

import pytest
from fastapi.testclient import TestClient

from tests.characterization import fixture_data
from readaloud.adapters.persistence.sqlite import SqliteStore
from readaloud.adapters.persistence.sqlite.migrator import migrate
from readaloud.adapters.storage.datadir import DataDirStore
from readaloud.apps.server.compat_app import create_app
from readaloud.apps.server.deps import ServerDeps
from readaloud.apps.server.routes.compat.common import section_status
from readaloud.base.clock import FakeClock
from readaloud.base.models import Block, ReplacementRule, SectionDoc, TextLayer, VoicePreset
from readaloud.base.vocab import Stage

from .conftest import IMPORT_OPTIONS, _old_schema_db

V1 = "/internal/v1"


@pytest.fixture
def server(tmp_path):
    db, data = tmp_path / "a.db", tmp_path / "data"
    _old_schema_db(db)
    data.mkdir()
    fixture_data.seed(db, data)
    migrate(db, now="2026-01-01 00:00:00", options=IMPORT_OPTIONS)
    clock = FakeClock("2026-01-01 00:00:00")
    deps = ServerDeps(store=SqliteStore(db), files=DataDirStore(data), clock=clock,
                      render_preset=lambda: VoicePreset.single("af_bella", "kokoro", legacy=True),
                      translate_config={"model": "test-profile", "repetition_penalty": 1.15})
    with TestClient(create_app(deps, run_startup_hook=False, pwa_dir=tmp_path / "none")) as client:
        yield client, deps, clock, data


def lease(client, pool, limit=1, **kw):
    r = client.post(f"{V1}/leases", json={"contract": "v1", "worker_id": "test-worker", "pool": pool, "limit": limit, **kw})
    assert r.status_code == 200, r.text
    return r.json()["leases"]


def test_translate_then_render_round_trip(server):
    client, deps, clock, data = server
    l29, l30 = lease(client, "translate", 2)
    assert (l29["section_id"], l30["section_id"]) == ("ch-novel-long-0029", "ch-novel-long-0030")
    assert l29["expires_at"] == "2026-01-01T00:10:00Z"
    assert l29["input"]["blocks"] == [{"id": "s0029.b0001", "text": "第29章 内容。"}, {"id": "s0029.b0002", "text": "第二段。"}]
    assert l29["config"] == {"model": "test-profile", "repetition_penalty": 1.15} and l29["config_hash"].startswith("sha256:")

    clock.advance(seconds=300)
    ack = client.post(f"{V1}/heartbeat", json={"contract": "v1", "worker_id": "test-worker", "lease_ids": [l29["lease_id"]]}).json()
    assert ack["accepted"] is True

    result = {"contract": "v1", "type": "translate_result", "lease_id": l29["lease_id"],
              "blocks": [{"id": "s0029.b0001", "text": "Chapter 29: Ye Mo arrives."},
                         {"id": "s0029.b0002", "text": "Second paragraph."}],
              "engine": {"id": "vllm", "version": "test"}}
    assert client.post(f"{V1}/results", json=result).json()["accepted"] is True
    assert (data / "sections" / "novel-long" / "ch-novel-long-0029.json").is_file()
    with deps.store.session() as s:
        assert section_status(s, "ch-novel-long-0029") == "translated"

    renders = {l["section_id"]: l for l in lease(client, "render", 20)}
    r29 = renders["ch-novel-long-0029"]
    assert [x["text"] for x in r29["input"]["sentences"]] == ["Chapter 29: Yeh Mo arrives.", "Second paragraph."]
    assert r29["input"]["preset"]["name"] == "legacy-af_bella"
    legacy = renders["ch-novel-long-0021"]          # translated before the migration: no section JSON yet
    assert [x["text"] for x in legacy["input"]["sentences"]] == ["Chapter 21 text.", "Second paragraph."]

    (data / "audio").mkdir(exist_ok=True)                 # the server records only audio it can see
    (data / "audio" / "x.mp3").write_bytes(b"\0" * 1000)
    (data / "audio" / "x.align.json").write_text("{}")
    done = {"contract": "v1", "type": "render_result", "lease_id": r29["lease_id"], "audio_key": "audio/x.mp3",
            "duration_s": 12.5, "bytes": 1000,
            "alignment": [{"block_id": "s0029.b0001", "start_s": 0, "end_s": 6.0},
                          {"block_id": "s0029.b0002", "start_s": 6.0, "end_s": 12.5}]}
    assert client.post(f"{V1}/results", json=done).json()["accepted"] is True
    with deps.store.session() as s:
        assert section_status(s, "ch-novel-long-0029") == "audio_ready"
        assert s.works.latest_render("ch-novel-long-0029").alignment.value == "full"


def test_late_result_failure_and_contract_version(server):
    client, deps, clock, data = server
    (l29,) = lease(client, "translate")
    clock.advance(seconds=601)
    late = {"contract": "v1", "type": "translate_result", "lease_id": l29["lease_id"], "blocks": [],
            "engine": {"id": "vllm"}}
    assert client.post(f"{V1}/results", json=late).json() == {"contract": "v1", "accepted": False,
                                                               "reason": "lease expired", "next_poll_s": 0}
    (again,) = lease(client, "translate")                  # the expired lease came back (attempt 1)
    assert again["section_id"] == "ch-novel-long-0029" and again["lease_id"] != l29["lease_id"]
    fail = {"contract": "v1", "type": "failure", "lease_id": again["lease_id"], "kind": "oom", "message": "CUDA OOM"}
    assert client.post(f"{V1}/results", json=fail).json()["reason"] == "job pending"

    r = client.post(f"{V1}/leases", json={"contract": "v2", "worker_id": "w", "pool": "translate"})
    assert r.status_code == 409 and r.json()["supported"] == ["v1"]


def test_idle_long_poll_returns_empty(server):
    client, deps, clock, data = server
    with deps.store.session() as s:
        s.queue.set_paused("novel-long", True, "2026-01-01 00:00:00")
    assert lease(client, "translate", 5, wait_s=1) == []


def test_validate_gate_sends_bad_translations_back(server):
    """Step 12: a translation with leftover Chinese never gets a render job; it goes back to
    translate, and after the attempt limit the section reads 'error' in the old API."""
    client, deps, clock, data = server
    bad_blocks = [{"id": "s0029.b0001", "text": "Chapter 29: 叶默 arrives."}, {"id": "s0029.b0002", "text": "Second paragraph."}]
    for attempt in range(1, 4):
        leases = [l for l in lease(client, "translate", 5) if l["section_id"] == "ch-novel-long-0029"]
        assert leases, f"attempt {attempt}: the section should be leased again"
        r = client.post(f"{V1}/results", json={"contract": "v1", "type": "translate_result", "lease_id": leases[0]["lease_id"],
                                                "blocks": bad_blocks, "engine": {"id": "vllm"}}).json()
        assert r["accepted"] is True and r["reason"].startswith("validate failed: cjk")
        clock.advance(seconds=700)          # let the other leases of this batch expire
    with deps.store.session() as s:
        assert section_status(s, "ch-novel-long-0029") == "error"
        rec = s.works.stage_record("ch-novel-long-0029", "validate")
        assert rec.state.value == "failed" and rec.detail["by_check"] == {"cjk": 2}   # translation + speech gate
        assert not [j for j in s.queue.jobs_for_section("ch-novel-long-0029") if j.stage.value == "render"]


def test_a_paragraph_cut_in_two_is_translated_as_one(server):
    """The lease has it whole, under the first piece's id; the result, the stored source and the narration use the same ids
    (D43). An ad that a rule takes out of the source isn't missed in the English."""
    client, deps, clock, data = server
    ad = "更多精彩内容请访问我们的网站并且记得收藏本站网址以便下次继续阅读最新章节谢谢大家的支持和理解"
    pieces = ["既然是他先动手，我当然也不会客", "气。", "他点了点头。" + ad]
    with deps.store.session() as s:
        s.rules.save_rule(ReplacementRule(id="r-ad", stage=Stage.TRANSLATE, work_id=None, find_text=ad, replace_text="",
                                          created_by=None, created_at="2026-01-01 00:00:00", updated_at="2026-01-01 00:00:00"))
    deps.files.write_doc(SectionDoc("novel-long", "ch-novel-long-0029", TextLayer(
        "zh", blocks=tuple(Block(f"s0029.b{i:04d}", t) for i, t in enumerate(pieces, 1)))))
    (l29,) = lease(client, "translate")
    assert l29["input"]["blocks"] == [{"id": "s0029.b0001", "text": "既然是他先动手，我当然也不会客气。"},
                                      {"id": "s0029.b0003", "text": "他点了点头。"}]
    ack = client.post(f"{V1}/results", json={
        "contract": "v1", "type": "translate_result", "lease_id": l29["lease_id"], "engine": {"id": "vllm"},
        "blocks": [{"id": "s0029.b0001", "text": "Since he struck first, I won't be polite."},
                   {"id": "s0029.b0003", "text": "He nodded."}]}).json()
    assert ack["accepted"] is True and not ack["reason"]
    doc = deps.files.read_doc("novel-long", "ch-novel-long-0029")
    for layer in (doc.source, doc.translation, doc.speech):
        assert [b.id for b in layer.blocks] == ["s0029.b0001", "s0029.b0003"]
    assert doc.meta["joined"] == {"s0029.b0001": pieces[:2]}
