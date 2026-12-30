"""The data dir is a network share whose file server restarts weekly (CUTOVER.md step 5.5). While it
is gone, nothing may be marked done that isn't fully on it, and the work must come back:

- server: a render is recorded only when its MP3 (with the reported size) and timing file are
  visible; a result whose files can't be written fails as a whole (503) and its lease stays,
  then expires back to pending and is leased again;
- worker: a failed write is a retryable failure and leaves no file under its final name.
"""

import numpy as np
import pytest

from readaloud.apps.worker import rendering
from readaloud.apps.worker.jobs import render_job
from readaloud.apps.server.routes.compat.common import section_status
from readaloud.contracts.v1 import Lease, StageFailure
from readaloud.core.ports.tts import SentenceAudio, TTSCapabilities

from .test_internal_v1 import V1, lease, server  # noqa: F401  (fixture)

TRANSLATION = [{"id": "s0029.b0001", "text": "Chapter 29: Ye Mo arrives."},
               {"id": "s0029.b0002", "text": "Second paragraph."}]


def _translate_result(lease_id):
    return {"contract": "v1", "type": "translate_result", "lease_id": lease_id, "blocks": TRANSLATION,
            "engine": {"id": "vllm", "version": "test"}}


def _render_result(lease_id, key="audio/x.mp3", size=1000):
    return {"contract": "v1", "type": "render_result", "lease_id": lease_id, "audio_key": key, "duration_s": 12.5,
            "bytes": size, "alignment": [{"block_id": "s0029.b0001", "start_s": 0, "end_s": 6.0},
                                         {"block_id": "s0029.b0002", "start_s": 6.0, "end_s": 12.5}]}


def _job_states(deps, section_id):
    with deps.store.session() as s:
        return sorted((j.stage.value, j.state.value) for j in s.queue.jobs_for_section(section_id))


def test_render_is_recorded_only_when_its_files_are_on_the_share(server):
    client, deps, clock, data = server
    l29 = lease(client, "translate", 1)[0]
    assert client.post(f"{V1}/results", json=_translate_result(l29["lease_id"])).json()["accepted"]
    r29 = next(l for l in lease(client, "render", 20) if l["section_id"] == "ch-novel-long-0029")

    r = client.post(f"{V1}/results", json=_render_result(r29["lease_id"]))          # share gone: no file
    assert r.status_code == 503 and "not found" in r.json()["detail"]
    (data / "audio").mkdir(exist_ok=True)
    (data / "audio" / "x.mp3").write_bytes(b"\0" * 400)                              # half-written
    r = client.post(f"{V1}/results", json=_render_result(r29["lease_id"]))
    assert r.status_code == 503 and "400 bytes" in r.json()["detail"]
    with deps.store.session() as s:
        assert s.works.latest_render("ch-novel-long-0029") is None
        assert section_status(s, "ch-novel-long-0029") != "audio_ready"
    assert ("render", "leased") in _job_states(deps, "ch-novel-long-0029")            # still leased, not done

    (data / "audio" / "x.mp3").write_bytes(b"\0" * 1000)                             # share back, file complete
    (data / "audio" / "x.align.json").write_text("{}")
    assert client.post(f"{V1}/results", json=_render_result(r29["lease_id"])).json()["accepted"] is True
    with deps.store.session() as s:
        assert section_status(s, "ch-novel-long-0029") == "audio_ready"


def test_a_failed_write_records_nothing_and_the_lease_comes_back(server, monkeypatch):
    client, deps, clock, data = server
    l29 = lease(client, "translate", 1)[0]

    def share_gone(*a, **k):
        raise OSError(5, "Input/output error (share unavailable)")

    monkeypatch.setattr(type(deps.files), "write_bytes", share_gone)
    r = client.post(f"{V1}/results", json=_translate_result(l29["lease_id"]))
    assert r.status_code == 503
    with deps.store.session() as s:
        assert s.works.stage_record("ch-novel-long-0029", "translate") is None or \
            s.works.stage_record("ch-novel-long-0029", "translate").state.value != "done"
    assert not (data / "sections" / "novel-long" / "ch-novel-long-0029.json").exists()
    assert ("translate", "leased") in _job_states(deps, "ch-novel-long-0029")
    monkeypatch.undo()                                                                 # the share is back

    clock.advance(seconds=601)                                                         # past the 600 s lease
    again = [l for l in lease(client, "translate", 5) if l["section_id"] == "ch-novel-long-0029"]
    assert again and again[0]["lease_id"] != l29["lease_id"]                           # leased again
    assert client.post(f"{V1}/results", json=_translate_result(again[0]["lease_id"])).json()["accepted"] is True
    assert client.post(f"{V1}/results", json=_translate_result(l29["lease_id"])).json()["accepted"] is False


class OneTTS:
    id = "fake"
    capabilities = TTSCapabilities(sample_rate=24000)

    def synthesize(self, text, preset):
        return SentenceAudio(np.zeros(2400, dtype=np.float32) + 0.1, 24000)


def _real_render_lease(client):
    l29 = lease(client, "translate", 1)[0]
    assert client.post(f"{V1}/results", json=_translate_result(l29["lease_id"])).json()["accepted"]
    r29 = next(l for l in lease(client, "render", 20) if l["section_id"] == "ch-novel-long-0029")
    return Lease.model_validate(r29)


@pytest.mark.parametrize("fail_at", ["mp3", "alignment"])
def test_worker_failed_write_is_retryable_and_leaves_no_final_file(server, tmp_path, monkeypatch, fail_at):
    client = server[0]
    lease_ = _real_render_lease(client)
    out = tmp_path / "worker_view_of_share"

    def gone(*a, **k):
        raise OSError(5, "Input/output error (share unavailable)")

    if fail_at == "mp3":
        monkeypatch.setattr(rendering, "encode_mp3", gone)
    else:
        real = rendering.Path.write_text

        def write_text(self, *a, **k):
            if self.name.endswith(".align.json.part"):
                real(self, "{\"half", encoding="utf-8")                 # half written, then the share drops
                raise OSError(5, "Input/output error (share unavailable)")
            return real(self, *a, **k)

        monkeypatch.setattr(rendering.Path, "write_text", write_text)
    res = render_job(lease_, OneTTS(), out, sentence_gap_s=0.1, block_gap_s=0.2)
    assert isinstance(res, StageFailure) and res.kind == "retryable"
    finals = [p for p in out.rglob("*") if p.is_file() and p.suffix in (".mp3", ".json")
              and not p.name.endswith((".part.mp3",))]
    assert not [p for p in finals if p.name.endswith(".align.json")]   # no timing file under its final name
    if fail_at == "mp3":
        assert not finals
