"""Voices made in the workbench (D57): added by the worker's machine, chosen by anybody, narrated only by a worker that can."""

from dataclasses import replace

import pytest

import readaloud.apps.cli.voices as cli
from readaloud.adapters.tts.kokoro_voices import pronunciation_of
from readaloud.adapters.voice_effects import read_workbench
from readaloud.apps.worker.performer import Performer
from readaloud.base.models import VoicePreset
from readaloud.core.ports.tts import TTSCapabilities
from tests.compat.test_uploads import ALAN, PORT, _add, _sections, api  # noqa: F401
from tests.compat.test_voice_choice import SELECT, VOICES, choose, heard, versions
from tests.compat.test_worker_end_to_end import FakeTTS, _worker

INTERNAL = "/internal/v1/voices"


class NoEffects:
    supported = frozenset()


class Kokoro(FakeTTS):
    id = "kokoro"
    capabilities = TTSCapabilities(sample_rate=24000, voice_features=frozenset({"delivery", "pronunciation:en-us", "pronunciation:en-gb"}))


def performer():
    return Performer(Kokoro(), NoEffects())


@pytest.fixture(autouse=True)
def quick_clips(monkeypatch):
    def clip(engine, preset, path):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(preset.hash.encode())
    monkeypatch.setattr(cli, "make_clip", clip)


def voice(blend=0.3, id="mine", **source):
    d = {"version": 1, "source": {"voice_a": "am_michael", "voice_b": "ff_siwis", "blend": blend, **source},
         "pitch": {"enabled": False}, "metallic": {"enabled": False}, "tone": {"enabled": False}}
    return read_workbench(d, id, "kokoro", pronunciation_of)


def add(api, v, name="Mine"):  # noqa: F811
    return cli.add(performer(), v, name, api.data, api)


def narrate(api, tts, times=40):  # noqa: F811
    w, _ = _worker(api, api.data, {"used": 0}, tts_cls=tts)
    w.long_poll_s = 0
    for _ in range(times):
        if w.render_once() == "idle":
            return


def listed(api, who=PORT):  # noqa: F811
    return {v["id"]: v for v in api.get(VOICES, headers=who).json()["voices"]}


def test_from_the_workbench_to_a_narrated_book(api):  # noqa: F811
    assert add(api, voice(prosody_from="af_heart")) is None
    first = api.get(VOICES, headers=ALAN).json()["voices"][0]
    assert (first["id"], first["name"], first["about"]) == ("mine", "Mine", "Mix of Michael and Siwis (French), with Heart’s rhythm")
    assert api.get(f"{VOICES}/mine/preview").content == voice(prosody_from="af_heart").preset.hash.encode()
    choose(api, PORT, "mine")
    id = _add(api)["work_id"]
    narrate(api, FakeTTS)                # a worker from before D57 would leave the rhythm out
    assert versions(api, id, PORT)[0] == {"mine": (0, 3, True)}
    narrate(api, performer)
    chapter = heard(api, _sections(api, id)[0]["id"], PORT)
    assert chapter["preset_hash"] == voice(prosody_from="af_heart").preset.hash
    out = api.get(f"/api/v2/works/{id}/narrations", headers=PORT).json()["yours"]
    assert (out["name"], out["earlier"], out["ready"]) == ("Mine", False, 3)


def test_a_worker_that_cannot_narrate_one_book_goes_on_with_the_next(api):  # noqa: F811
    add(api, voice())
    choose(api, PORT, "mine")
    first = _add(api)["work_id"]
    from tests.unit.documents.made_up_books import epub
    second = _add(api, epub({"1.xhtml": "<h1>Chapter 1</h1>" + "<p>The ferry left before the bell had finished ringing.</p>" * 9}), who=ALAN)["work_id"]
    narrate(api, FakeTTS)
    assert versions(api, second, ALAN)[0] == {"af_bella": (1, 0, True)} and versions(api, first, PORT)[0]["mine"][0] == 0


def test_a_changed_voice_leaves_started_books_alone(api):  # noqa: F811
    add(api, voice())
    choose(api, PORT, "mine")
    id = _add(api)["work_id"]
    narrate(api, performer, 1)
    assert add(api, voice(0.6), "Mine, warmer") is None
    out = api.get(f"/api/v2/works/{id}/narrations", headers=PORT).json()
    assert [(n["name"], n["earlier"], n["ready"], n["waiting"], n["heard"]) for n in out["narrations"]] == [("Mine, warmer", True, 1, 2, True)]
    assert not out["yours"]["earlier"] and out["yours"]["missing"] > 0
    assert listed(api)["mine"]["name"] == "Mine, warmer" and len([v for v in listed(api).values() if "about" in v]) == 1


def test_a_removed_voice_is_not_offered_but_keeps_its_books(api):  # noqa: F811
    add(api, voice())
    choose(api, PORT, "mine")
    id = _add(api)["work_id"]
    narrate(api, performer)
    refused = api.delete(f"{INTERNAL}/mine").json()
    assert not refused["accepted"] and "chosen" in refused["reason"]
    choose(api, PORT, "af_bella")
    assert api.delete(f"{INTERNAL}/mine").json()["accepted"] and "mine" not in listed(api)
    assert not api.delete(f"{INTERNAL}/mine").json()["accepted"]
    assert api.put(SELECT, json={"voice": "mine"}, headers=PORT).status_code == 404 == api.get(f"{VOICES}/mine/preview").status_code
    assert versions(api, id, PORT)[0] == {"mine": (3, 0, True)}
    assert heard(api, _sections(api, id)[0]["id"], PORT)["audio_url"]
    add(api, voice())
    assert "mine" in listed(api)


def test_what_the_server_refuses(api):  # noqa: F811
    assert "taken" in add(api, voice(id="af_bella"))
    assert "no name" in add(api, voice(), " ")
    v = voice()
    assert "kokoro" in add(api, replace(v, preset=replace(v.preset, engine="other")))
    body = {"id": "mine", "name": "Mine", "preset": voice(0.5).preset.to_dict()}
    assert "shared drive" in api.post(INTERNAL, json=body).json()["reason"]        # no clip was made
    assert api.get(INTERNAL).json()["voices"] == []


def test_the_worker_token_guards_it(api):  # noqa: F811
    api.deps.internal_token = "test-worker-token-0123456789"
    assert api.get(INTERNAL).status_code == api.delete(f"{INTERNAL}/mine").status_code == 401


def test_a_book_in_a_british_voice_keeps_its_american_narration(api):  # noqa: F811
    choose(api, PORT, "am_michael")
    id = _add(api)["work_id"]
    with api.deps.store.session() as s:          # as it was before D57
        old = s.works.ensure_preset(VoicePreset.single("bm_george", "kokoro", legacy=True), api.deps.now())
        s.queue.change_narration(id, s.library.narration("port@example.com", id), old, "x", api.deps.now())
        s.library.choose_narration("port@example.com", id, old)
    narrate(api, FakeTTS)
    choose(api, PORT, "bm_george")
    out = api.get(f"/api/v2/works/{id}/narrations", headers=PORT).json()
    assert [(n["name"], n["earlier"], n["ready"]) for n in out["narrations"]] == [("George", True, 3)]
    assert out["yours"]["missing"] == 3 and not out["yours"]["earlier"]


def test_finding_the_voices_file(tmp_path):
    with pytest.raises(ValueError, match="workbench_voices"):
        cli.find("mine", "")
    with pytest.raises(ValueError, match="there is no"):
        cli.find("mine", str(tmp_path))
    (tmp_path / "mine.json").write_text("{}")
    assert cli.find("mine", str(tmp_path)) == tmp_path / "mine.json" == cli.find(str(tmp_path / "mine.json"), "")
