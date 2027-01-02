"""Importing a voice in the app (D59): the file, its sample from the worker, and what is refused."""

import pytest

from tests.compat.test_added_voices import Kokoro, listed, narrate, performer
from tests.compat.test_uploads import ALAN, PORT, _add, api  # noqa: F401
from tests.compat.test_voice_choice import SELECT, VOICES, choose, versions
from tests.compat.test_worker_end_to_end import FakeTTS

URL = "/api/v2/voices"


def file(**source):
    return {"version": 1, "name": "dusk", "notes": "", "created": "2027-01-02T10:00:00", "output": {"target_lufs": -14.5},
            "source": {"voice_a": "am_michael", "voice_b": "ff_siwis", "blend": 0.3, "pronounce": {"CALVIN": "Calvin"}, **source},
            **{op: {"enabled": False} for op in ("pitch", "metallic", "lofi", "tone", "speaker")}}


def bring(api, name="Dusk", f=None, **more):  # noqa: F811
    return api.post(URL, json={"name": name, "file": f or file(), **more}, headers=PORT)


def mine(api, id="own-dusk"):  # noqa: F811
    return listed(api, ALAN)[id]


def test_from_the_file_to_a_voice_everybody_can_choose(api):  # noqa: F811
    out = bring(api, "  Dusk ")
    assert out.json() == {"id": "own-dusk", "name": "Dusk", "left_out": []}
    assert mine(api)["state"] == "waiting" and mine(api)["about"] == "Mix of Michael and Siwis (French)"
    assert api.put(SELECT, json={"voice": "own-dusk"}, headers=PORT).status_code == 409
    narrate(api, FakeTTS)                 # a worker that can't make the voice doesn't get it
    assert mine(api)["state"] == "waiting"
    book = _add(api)["work_id"]
    narrate(api, performer, 1)            # the sample goes before chapters
    assert mine(api)["state"] == "ready" and sum(v[0] for v in versions(api, book, PORT)[0].values()) == 0
    clip = api.get(f"{VOICES}/own-dusk/preview")
    assert clip.status_code == 200 and len(clip.content) > 1000
    assert not (api.data / "audio" / "samples" / "own-dusk").exists()
    choose(api, ALAN, "own-dusk")


def test_a_voice_of_the_same_name_is_only_replaced_when_asked(api):  # noqa: F811
    bring(api)
    narrate(api, performer, 1)
    again = bring(api, "dusk", file(blend=0.6))
    assert again.status_code == 409 and "already a voice called Dusk" in again.json()["detail"]
    assert mine(api)["state"] == "ready"
    assert bring(api, "Dusk", file(blend=0.6), replace=True).json()["id"] == "own-dusk"
    assert mine(api)["state"] == "waiting"
    narrate(api, performer, 1)
    assert mine(api)["state"] == "ready"


def test_a_sample_lost_in_a_restart_is_found_again(api):  # noqa: F811
    bring(api)
    api.deps.samples = type(api.deps.samples)()
    narrate(api, performer, 1)
    assert mine(api)["state"] == "ready"


def test_a_sample_the_worker_never_brought_back_is_handed_out_again(api):  # noqa: F811
    bring(api)
    desk, can = api.deps.samples, sorted(performer().capabilities.voice_features)
    first = desk.lease(api.deps, can)
    assert desk.lease(api.deps, can) is None
    preset, _ = desk.out[first.lease_id]
    desk.out[first.lease_id] = (preset, api.deps.clock.now().replace(year=2000))
    assert desk.lease(api.deps, can).input.render_key == first.input.render_key


def test_a_voice_that_cannot_be_recorded_says_why_and_can_be_imported_again(api):  # noqa: F811
    class Broken(Kokoro):
        def synthesize(self, text, preset):
            raise RuntimeError("out of memory")
    bring(api)
    narrate(api, Broken, 5)
    assert mine(api)["state"] == "failed" and "out of memory" in mine(api)["problem"]
    bring(api, replace=True)
    assert mine(api)["state"] == "waiting"
    narrate(api, performer, 1)
    assert mine(api)["state"] == "ready"


def test_removing_it_and_bringing_it_back(api):  # noqa: F811
    bring(api)
    narrate(api, performer, 1)
    choose(api, ALAN, "own-dusk")
    refused = api.delete(f"{URL}/own-dusk", headers=PORT)
    assert refused.status_code == 409 and "chosen" in refused.json()["detail"]
    choose(api, ALAN, "af_bella")
    assert api.delete(f"{URL}/own-dusk", headers=PORT).status_code == 204 and "own-dusk" not in listed(api)
    assert api.delete(f"{URL}/own-dusk", headers=PORT).status_code == 404 == api.delete(f"{URL}/af_bella", headers=PORT).status_code
    assert bring(api).json()["id"] == "own-dusk" and mine(api)["state"] == "ready"      # its sample is still there


@pytest.mark.parametrize("name, f, why", [
    (" ", file(), "needs a name"),
    ("Bella", file(), "come with the app"),
    ("X", {"some": "other file"}, "isn't a voice"),
    ("X", file(speed="fast"), "isn't a voice"),
    ("X", file(voice_a=["am_michael"]), "isn't a voice"),
    ("X", file(voice_a="../../secret.pt"), "the app doesn't have"),
    ("X", file(prosody_from="xx_nobody"), "the app doesn't have"),
    ("X", {**file(), "cadence": {"enabled": True, "gap_ms": 1e12}}, "pause"),
    ("X", {**file(), "version": 2}, "isn't a voice"),
    ("X", {**file(), "extra": "x" * 200_000}, "isn't a voice")])
def test_what_is_refused(api, name, f, why):  # noqa: F811
    out = bring(api, name, f)
    assert out.status_code == 422 and why in out.json()["detail"]
    assert not [v for v in listed(api) if v.startswith("own-")]


def test_names_that_come_to_the_same_id_are_two_voices(api):  # noqa: F811
    assert [bring(api, n).json()["id"] for n in ("Dusk!", "Dusk?")] == ["own-dusk", "own-dusk-2"]
    assert bring(api, "暮").json()["id"].startswith("own-") and bring(api, "夜").status_code == 200
    assert len([v for v in listed(api) if v.startswith("own-")]) == 4


def test_the_settings_that_are_not_taken_over_are_told(api):  # noqa: F811
    assert "word fixes" in bring(api, f=file(pronounce={"Xiao": "Shao"})).json()["left_out"][0]


def test_the_server_reads_voice_files_without_the_audio_packages():
    import subprocess
    import sys
    code = ("import sys\nfor m in ('numpy', 'pyworld', 'pedalboard', 'scipy'): sys.modules[m] = None\n"
            "import readaloud.adapters.voice_effects.workbench, readaloud.adapters.tts.kokoro_voices")
    subprocess.run([sys.executable, "-c", code], check=True)
