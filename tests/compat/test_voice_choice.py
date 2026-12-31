"""A voice per person, and several narrations of one book (D34, D36)."""

import json

import app.api.settings
from readaloud.adapters.persistence.sqlite import SqliteStore
from readaloud.base.models import VoicePreset
from readaloud.base.vocab import JobState, Stage
from readaloud.core.ports.tts import SentenceAudio
from tests.compat.test_uploads import ALAN, PORT, _add, _sections, _work, api  # noqa: F401
from tests.compat.test_worker_end_to_end import FakeTTS, _worker

SELECT = "/api/settings/voices/select"
VOICES = "/api/settings/voices"


def key(voice):
    return VoicePreset.single(voice, "kokoro", legacy=True).hash


BELLA, MICHAEL = key("af_bella"), key("am_michael")


class TwoSpeeds(FakeTTS):
    """Michael takes twice as long over everything."""

    def synthesize(self, text, preset):
        a = super().synthesize(text, preset)
        return SentenceAudio(a.samples.repeat(2), a.sample_rate) if preset.voices[0].id == "am_michael" else a


def choose(api, who, voice):  # noqa: F811
    assert api.put(SELECT, json={"voice": voice}, headers=who).json() == {"status": "ok", "voice": voice}


def narrate(api, work_id, times=20):  # noqa: F811
    w, _ = _worker(api, api.data, {"used": 0}, tts_cls=TwoSpeeds)
    for _ in range(times):
        with api.deps.store.reading() as s:
            if not s.queue.narrations_waiting(work_id):
                return
        w.render_once()


def render_jobs(api, work_id):  # noqa: F811
    with api.deps.store.reading() as s:
        return [[(j.render_key, j.state, j.priority_hint) for j in s.queue.jobs_for_section(x.id) if j.stage is Stage.RENDER
                 and j.state is not JobState.CANCELLED] for x in s.works.sections(work_id)]


def versions(api, work_id, who):  # noqa: F811
    out = api.get(f"/api/v2/works/{work_id}/narrations", headers=who).json()
    return {n["voice"]: (n["ready"], n["waiting"], n["heard"]) for n in out["narrations"]}, out["yours"]


def heard(api, section, who):  # noqa: F811
    return api.get(f"/api/v2/sections/{section}", headers=who).json()["render"]


def waiting(voice):
    return [[(key(voice), JobState.PENDING, 1)]] + [[(key(voice), JobState.PENDING, 0)]] * 2


def test_a_choice_is_the_persons_own_and_survives_a_restart(api, tmp_path, monkeypatch):  # noqa: F811
    monkeypatch.setattr(app.api.settings, "BASE_DIR", tmp_path / "no-config-here")     # as on the server
    choose(api, PORT, "am_michael")
    assert api.get(VOICES, headers=PORT).json()["current_voice"] == "am_michael"
    assert api.get(VOICES, headers=ALAN).json()["current_voice"] == "af_bella"
    with SqliteStore(api.deps.store.path).reading() as s:
        assert json.loads(s.library.settings("port@example.com")["voice"]) == "am_michael"


def test_the_shared_voice_of_before_counts_until_somebody_chooses(api):  # noqa: F811
    with api.deps.store.session() as s:
        s.compat.set_setting("voice", "bm_george")
    assert api.get(VOICES, headers=ALAN).json()["current_voice"] == "bm_george"


def test_an_unknown_voice_changes_nothing(api):  # noqa: F811
    assert api.put(SELECT, json={"voice": "xx_nobody"}).status_code == 404
    assert api.get(VOICES).json()["current_voice"] == "af_bella"


def test_a_book_nobody_has_narrated_yet_follows_whoever_added_it(api):  # noqa: F811
    id = _add(api, share=True)["work_id"]
    assert render_jobs(api, id) == waiting("af_bella")
    choose(api, ALAN, "bm_george")
    assert render_jobs(api, id) == waiting("af_bella")
    for voice in ("am_michael", "am_michael", "af_bella", "am_michael"):
        choose(api, PORT, voice)
        assert render_jobs(api, id) == waiting(voice)


def test_a_chapter_being_narrated_then_is_done_again_in_the_new_voice(api):  # noqa: F811
    id = _add(api)["work_id"]
    with api.deps.store.session() as s:
        first = s.queue.active_jobs(s.works.sections(id)[0].id)[0]
        s.queue.mark_leased(first.id, "lease-1", "w1", "2099-01-01 00:00:00", api.deps.now())
    choose(api, PORT, "am_michael")
    assert sorted(render_jobs(api, id)[0]) == sorted([(BELLA, JobState.LEASED, 1), (MICHAEL, JobState.PENDING, 1)])
    assert render_jobs(api, id)[1:] == waiting("am_michael")[1:]


def test_a_started_book_keeps_its_voice_when_somebody_changes_theirs(api):  # noqa: F811
    id = _add(api)["work_id"]
    narrate(api, id, 1)
    choose(api, PORT, "am_michael")
    assert versions(api, id, PORT)[0] == {"af_bella": (1, 2, True)}


def test_ports_story(api):  # noqa: F811
    """Port adds a book in Michael's voice; Alan gets that one, asks for Bella's, and both switch as they like."""
    choose(api, PORT, "am_michael")
    id = _add(api, share=True)["work_id"]
    narrate(api, id)
    api.put(f"/api/v2/library/{id}", headers=ALAN)
    assert versions(api, id, ALAN)[0] == {"am_michael": (3, 0, True)}
    yours = versions(api, id, ALAN)[1]
    assert (yours["voice"], yours["ready"], yours["missing"]) == ("af_bella", 0, 3) and yours["missing_s"] > 0

    asked = api.post(f"/api/v2/works/{id}/narrations", json={}, headers=ALAN).json()
    assert asked["yours"]["waiting"] == 3 and asked["yours"]["missing"] == 0
    assert _work(api, id, ALAN)["status_counts"] == {"audio_ready": 3} == _work(api, id, PORT)["status_counts"]
    narrate(api, id, 1)
    first, second, _ = [x["id"] for x in _sections(api, id, ALAN)]
    assert heard(api, first, ALAN)["preset_hash"] == MICHAEL        # the newer audio isn't what he hears

    api.put(f"/api/v2/library/{id}/narration", json={"id": BELLA}, headers=ALAN)
    assert _work(api, id, ALAN)["status_counts"] == {"audio_ready": 1, "translated": 2}
    assert _work(api, id, PORT)["status_counts"] == {"audio_ready": 3}
    assert heard(api, second, ALAN) is None and heard(api, second, PORT)["preset_hash"] == MICHAEL
    narrate(api, id)
    mine, his = (heard(api, second, who) for who in (PORT, ALAN))
    assert mine["duration_s"] > his["duration_s"] + 1 and mine["audio_url"] != his["audio_url"]
    assert api.get(mine["audio_url"], headers=ALAN).content != api.get(his["audio_url"], headers=ALAN).content
    assert api.get(mine["seekable_url"], headers=ALAN).content != api.get(his["seekable_url"], headers=ALAN).content
    api.put(f"/api/v2/library/{id}/narration", json={"id": BELLA}, headers=PORT)
    assert heard(api, second, PORT) == his
    assert versions(api, id, PORT)[0] == {"am_michael": (3, 0, False), "af_bella": (3, 0, True)}


def test_the_place_moves_to_the_same_sentence(api):  # noqa: F811
    choose(api, PORT, "am_michael")
    id = _add(api)["work_id"]
    choose_bella = lambda: api.post(f"/api/v2/works/{id}/narrations", json={"id": None}, headers=PORT)  # noqa: E731
    narrate(api, id)
    choose(api, PORT, "af_bella")
    choose_bella()
    narrate(api, id)
    first = _sections(api, id)[0]["id"]
    text = lambda: [x for p in api.get(f"/api/v2/sections/{first}/text", headers=PORT).json()["paragraphs"] for x in p["sentences"]]  # noqa: E731
    slow = text()[1]
    api.put(f"/api/v2/library/{id}/progress", json={"section_id": first, "position_s": (slow["start_s"] + slow["end_s"]) / 2, "speed": 1.5}, headers=PORT)
    api.put(f"/api/v2/library/{id}/narration", json={"id": BELLA}, headers=PORT)
    fast = text()[1]
    now = api.get(f"/api/v2/library/{id}/progress", headers=PORT).json()
    assert fast["end_s"] < slow["end_s"] and abs(now["position_s"] - (fast["start_s"] + fast["end_s"]) / 2) < 0.05 and now["speed"] == 1.5


def test_an_old_book_can_get_a_second_voice_and_keeps_the_first_for_the_others(api):  # noqa: F811
    """Books from before: their audio has no timings, and nobody ever chose a voice for them."""
    with api.deps.store.reading() as s:
        counts = s.works.status_counts([w.id for w in s.works.list_works()])
        id = max(counts, key=lambda w: counts[w].get("audio_ready", 0))
    ready = counts[id]["audio_ready"]
    choose(api, PORT, "am_michael")
    api.put(f"/api/v2/library/{id}", headers=ALAN)
    before = versions(api, id, PORT)[1]["missing"]
    assert before >= ready
    api.post(f"/api/v2/works/{id}/narrations", json={}, headers=PORT)
    assert _work(api, id, ALAN)["status_counts"]["audio_ready"] == ready
    api.put(f"/api/v2/library/{id}/narration", json={"id": MICHAEL}, headers=PORT)
    now = versions(api, id, PORT)
    assert now[0]["am_michael"] == (0, before, True) and now[0]["af_bella"][2] is False
    assert versions(api, id, ALAN)[0]["af_bella"][2] is True


def test_a_version_can_be_stopped_unless_somebody_hears_it(api):  # noqa: F811
    id = _add(api, share=True)["work_id"]
    narrate(api, id)
    choose(api, PORT, "am_michael")
    api.post(f"/api/v2/works/{id}/narrations", json={}, headers=PORT)
    assert api.delete(f"/api/v2/works/{id}/narrations/{BELLA}", headers=PORT).status_code == 409
    assert api.delete(f"/api/v2/works/{id}/narrations/{MICHAEL}", headers=PORT).status_code == 204
    assert versions(api, id, PORT)[0] == {"af_bella": (3, 0, True)}


def test_only_who_can_see_the_book_and_only_versions_it_has(api):  # noqa: F811
    id = _add(api)["work_id"]
    for method, path, body in (("GET", f"works/{id}/narrations", None), ("POST", f"works/{id}/narrations", {}),
                               ("PUT", f"library/{id}/narration", {"id": BELLA}), ("DELETE", f"works/{id}/narrations/{BELLA}", None)):
        assert api.request(method, f"/api/v2/{path}", json=body, headers=ALAN).status_code == 404
    assert api.put(f"/api/v2/library/{id}/narration", json={"id": MICHAEL}, headers=PORT).status_code == 404
