"""Choosing the narration voice (D33): kept in the database, and used for every chapter not narrated yet."""

import app.api.settings
from readaloud.adapters.persistence.sqlite import SqliteStore
from readaloud.base.models import VoicePreset
from readaloud.base.vocab import JobState, Stage
from tests.compat.test_uploads import _add, _sections, api  # noqa: F401

SELECT = "/api/settings/voices/select"
VOICES = "/api/settings/voices"


def key(voice):
    return VoicePreset.single(voice, "kokoro", legacy=True).hash


def render_jobs(api, work_id):
    with api.deps.store.reading() as s:
        return [[(j.render_key, j.state, j.priority_hint) for j in s.queue.jobs_for_section(x.id) if j.stage is Stage.RENDER
                 and j.state is not JobState.CANCELLED] for x in s.works.sections(work_id)]


def test_a_choice_needs_no_config_file_and_survives_a_restart(api, tmp_path, monkeypatch):
    monkeypatch.setattr(app.api.settings, "BASE_DIR", tmp_path / "no-config-here")     # as on the server
    assert api.get(VOICES).json()["current_voice"] == "af_bella"
    assert api.put(SELECT, json={"voice": "am_michael"}).json() == {"status": "ok", "voice": "am_michael"}
    assert api.get(VOICES).json()["current_voice"] == "am_michael"
    with SqliteStore(api.deps.store.path).reading() as s:
        assert s.compat.setting("voice") == "am_michael"


def test_an_unknown_voice_changes_nothing(api):
    assert api.put(SELECT, json={"voice": "xx_nobody"}).status_code == 404
    assert api.get(VOICES).json()["current_voice"] == "af_bella"


def test_waiting_chapters_get_the_new_voice_and_back(api):
    id = _add(api)["work_id"]
    waiting = lambda voice: [[(key(voice), JobState.PENDING, 1)]] + [[(key(voice), JobState.PENDING, 0)]] * 2  # noqa: E731
    assert render_jobs(api, id) == waiting("af_bella")
    for voice in ("am_michael", "am_michael", "af_bella", "am_michael"):
        assert api.put(SELECT, json={"voice": voice}).status_code == 200
        assert render_jobs(api, id) == waiting(voice)
    added_later = _add(api, who={"Tailscale-User-Login": "third@example.com"})["work_id"]
    assert render_jobs(api, added_later) == waiting("am_michael")


def test_a_chapter_being_narrated_and_a_finished_one_keep_their_voice(api):
    id = _add(api)["work_id"]
    with api.deps.store.session() as s:
        first, second, _ = [s.queue.active_jobs(x.id)[0] for x in s.works.sections(id)]
        s.queue.mark_leased(first.id, "lease-1", "w1", "2099-01-01 00:00:00", api.deps.now())
        s.queue.finish_active(second.section_id, JobState.DONE, api.deps.now())
    api.put(SELECT, json={"voice": "am_michael"})
    assert render_jobs(api, id) == [[(key("af_bella"), JobState.LEASED, 1)], [(key("af_bella"), JobState.DONE, 0)],
                                    [(key("am_michael"), JobState.PENDING, 0)]]
