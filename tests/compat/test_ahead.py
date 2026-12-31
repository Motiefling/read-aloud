"""Chapters ready ahead of each listener, over the API (DESIGN_LOG D42). A made-up novel of 60 chapters; "the worker" here
marks a chapter's jobs done and gives it audio, so what is asked is only which chapters come and in what order."""

import pytest

from readaloud.base.models import Render, Section, StageRecord, Work
from readaloud.base.vocab import Alignment, JobState, Pool, Stage, StageState, WorkKind
from readaloud.core.queue import rules
from tests.compat.test_uploads import ALAN, PORT, _add, api  # noqa: F401
from tests.compat.test_voice_choice import BELLA, MICHAEL, choose as choose_voice

T0 = "2026-01-01 00:00:00"


@pytest.fixture
def novel(api):  # noqa: F811
    return _novel(api, "novel")


def _novel(api, id, chapters=60):  # noqa: F811
    with api.deps.store.session() as s:
        for e in s.queue.entries():
            s.queue.set_paused(e.work_id, True, T0)          # what the fixture has queued stays out of it
        s.works.save_work(Work(id=id, title=id, source_lang="zh", kind=WorkKind.WEB_SERIAL, created_at=T0, updated_at=T0))
        for n in range(1, chapters + 1):
            s.works.add_section(Section(id=f"{id}-{n}", work_id=id, ordinal=n, number=n, created_at=T0))
            for stage in (Stage.ACQUIRE, Stage.NORMALIZE):
                s.works.record_stage(StageRecord(section_id=f"{id}-{n}", stage=stage, state=StageState.DONE, input_hash="h",
                                                 config_hash="c", output_key="k", updated_at=T0))
    return id


def ahead(api, who, id, chapters=None):  # noqa: F811
    res = api.put(f"/api/v2/works/{id}/ahead", json={"chapters": chapters}, headers=who)
    assert res.status_code == 200, res.text
    return res.json()


def listen(api, who, id, n):  # noqa: F811
    assert api.put(f"/api/v2/library/{id}/progress", json={"section_id": f"{id}-{n}", "position_s": 1}, headers=who).status_code == 200


def work(api, voices=(BELLA,), limit=1000):  # noqa: F811
    """Does everything that is due, one chapter after the other. Returns their names in that order."""
    made = []
    while len(made) < limit:
        with api.deps.store.session() as s:
            found = [c for pool in (Pool.RENDER, Pool.TRANSLATE) for c in rules.pick(s.queue.lease_candidates(pool, 1), 1)]
            if not found:
                return made
            c = found[0]
            job = s.queue.job(c.job_id)
            s.queue.set_state(job.id, JobState.DONE, 0, T0)
            if job.stage is Stage.TRANSLATE:
                for v in voices:
                    s.queue.enqueue(c.section_id, Stage.RENDER, T0, render_key=v, input_hash="h", config_hash="c", priority_hint=job.priority_hint)
                s.works.record_stage(StageRecord(section_id=c.section_id, stage=Stage.TRANSLATE, state=StageState.DONE, input_hash="h",
                                                 config_hash="c", output_key="k", updated_at=T0))
            else:
                s.works.save_render(Render(section_id=c.section_id, preset_hash=job.render_key, input_hash="h", alignment=Alignment.NONE,
                                           created_at=T0, audio_key="a.mp3", duration_s=60))
                made.append(c.section_id if len(voices) == 1 else (c.section_id, job.render_key))
    return made


def names(id, first, last):
    return [f"{id}-{n}" for n in range(first, last + 1)]


def in_queue(api, who, id):  # noqa: F811
    return next(i for i in api.get("/api/v2/queue", headers=who).json() if i["work_id"] == id)


def test_alans_story(api, novel):  # noqa: F811
    """The whole novel is queued once. Ten chapters come, it rests, and it goes on by itself when he has heard half."""
    state = ahead(api, ALAN, novel, 10)
    assert state["in_queue"] and state["to_do"] == state["soon"] == 10
    assert work(api) == names(novel, 1, 10)
    item = in_queue(api, ALAN, novel)
    assert (item["to_do"], item["paused"], item["ahead"]["ready"]) == (0, False, 10), "it rests"
    for n in range(1, 5):
        listen(api, ALAN, novel, n)
        assert work(api) == []
    listen(api, ALAN, novel, 5)
    assert in_queue(api, ALAN, novel)["to_do"] == 5
    assert work(api) == names(novel, 11, 15)
    more = api.post(f"/api/v2/works/{novel}/ahead/more", headers=ALAN).json()
    assert more["to_do"] == 10
    assert work(api) == names(novel, 16, 25)
    listen(api, ALAN, novel, 50)
    assert work(api) == names(novel, 50, 60), "nothing in between"
    assert ahead(api, ALAN, novel, "whole")["ahead"]["keep"] is None
    assert work(api) == names(novel, 26, 49)


def test_everybodys_next_chapters_come_before_the_rest_of_a_whole_book(api, novel):  # noqa: F811
    other = _novel(api, "other")
    ahead(api, PORT, novel, "whole")
    ahead(api, ALAN, other, 10)
    assert work(api) == names(novel, 1, 25) + names(other, 1, 10) + names(novel, 26, 60)


def test_a_paused_book_goes_on_a_few_chapters_at_a_time_and_only_when_somebody_says_so(api, novel):  # noqa: F811
    """The 39 books paused in the first app: no plan, everything waiting."""
    with api.deps.store.session() as s:
        s.queue.add(novel, T0, paused=True)
        for n in range(1, 61):
            s.queue.enqueue(f"{novel}-{n}", Stage.TRANSLATE, T0, input_hash="h", config_hash="c")
    listen(api, ALAN, novel, 3)
    item = in_queue(api, ALAN, novel)
    assert item["paused"] and item["ahead"] is None and item["to_do"] == 0
    assert work(api) == []
    assert ahead(api, ALAN, novel)["ahead"] == {"keep": 25, "paused": False, "place": 3, "ready": 0}
    assert work(api) == names(novel, 3, 28)


def test_a_book_without_a_plan_that_isnt_paused_is_made_to_the_end_as_before(api, novel):  # noqa: F811
    api.post(f"/api/queue/{novel}")
    assert in_queue(api, ALAN, novel)["to_do"] == 60
    listen(api, ALAN, novel, 3)
    assert work(api) == names(novel, 1, 60)


def test_two_listeners_at_different_places(api, novel):  # noqa: F811
    ahead(api, ALAN, novel, 10)
    work(api)
    listen(api, PORT, novel, 1)                              # playing gives a plan, or Port would stop at chapter 10
    assert work(api) == names(novel, 11, 26)
    listen(api, ALAN, novel, 40)
    listen(api, PORT, novel, 2)
    assert work(api) == names(novel, 40, 50)
    ahead(api, PORT, novel, "none")
    mine, his = in_queue(api, PORT, novel), in_queue(api, ALAN, novel)
    assert mine["ahead"]["paused"] and mine["for_others"] and not mine["paused"] and not his["ahead"]["paused"]
    listen(api, PORT, novel, 20)
    listen(api, ALAN, novel, 46)
    assert work(api) == names(novel, 51, 56), "only Alan's"
    ahead(api, ALAN, novel, "none")
    assert in_queue(api, ALAN, novel)["paused"] and in_queue(api, PORT, novel)["paused"]
    assert ahead(api, ALAN, novel)["ahead"]["keep"] == 10, "as he chose before"
    assert in_queue(api, PORT, novel)["ahead"]["paused"], "and Port's stays paused"


def test_each_voice_only_for_the_chapters_its_listener_is_near(api, novel):  # noqa: F811
    ahead(api, ALAN, novel, 10)
    ahead(api, PORT, novel, 10)
    with api.deps.store.session() as s:
        for v, voice in ((BELLA, "af_bella"), (MICHAEL, "am_michael")):
            s.con.execute("INSERT OR IGNORE INTO voice_presets (hash, name, body, created_at) VALUES (?, ?, '{}', ?)", (v, voice, T0))
        s.library.choose_narration("alan@example.com", novel, BELLA)
        s.library.choose_narration("port@example.com", novel, MICHAEL)
    listen(api, PORT, novel, 30)
    made = work(api, voices=(BELLA, MICHAEL))
    assert sorted(made) == sorted([(x, BELLA) for x in names(novel, 1, 10)] + [(x, MICHAEL) for x in names(novel, 30, 40)])


def test_one_chapter_asked_for_by_itself_comes_first_wherever_it_is(api, novel):  # noqa: F811
    ahead(api, ALAN, novel, 10)
    work(api, limit=3)
    _with_text(api, novel, 55)
    assert api.post(f"/api/novels/{novel}/chapters/55/retry", headers=ALAN).status_code == 200
    assert work(api) == [f"{novel}-55", *names(novel, 4, 10)]


def _with_text(api, id, n):  # noqa: F811
    with api.deps.store.session() as s:
        s.works.record_stage(StageRecord(section_id=f"{id}-{n}", stage=Stage.NORMALIZE, state=StageState.DONE, input_hash="h",
                                         config_hash="c", output_key="real.json", updated_at=T0))
        api.deps.files.write_bytes("real.json", b"{}")


@pytest.mark.parametrize("paused", [True, False])
def test_one_chapter_of_a_book_that_isnt_theirs_doesnt_put_it_on_their_shelf(api, novel, paused):  # noqa: F811
    """`paused`: the book is in the queue and paused, so the chapter waits for "Continue"; else it isn't in the queue."""
    with api.deps.store.session() as s:
        if paused:
            s.queue.add(novel, T0, paused=True)
        for n in range(1, 61):
            s.queue.enqueue(f"{novel}-{n}", Stage.TRANSLATE, T0, input_hash="h", config_hash="c")
    _with_text(api, novel, 55)
    assert api.post(f"/api/novels/{novel}/chapters/55/retry", headers=PORT).status_code == 200
    assert novel not in [b["work_id"] for b in api.get("/api/v2/library", headers=PORT).json()]
    assert work(api) == ([] if paused else [f"{novel}-55"])


def test_removing_it_from_the_queue_and_putting_it_back_goes_on_where_it_was(api, novel):  # noqa: F811
    ahead(api, ALAN, novel, 10)
    work(api, limit=4)
    api.delete(f"/api/queue/{novel}")
    assert work(api) == []
    api.post(f"/api/queue/{novel}")
    assert work(api) == names(novel, 5, 10)


def test_taking_it_off_the_shelf_doesnt_start_the_rest(api, novel):  # noqa: F811
    ahead(api, ALAN, novel, 10)
    api.delete(f"/api/v2/library/{novel}", headers=ALAN)
    assert work(api) == []


def test_a_file_is_made_whole_and_a_new_novel_25_at_a_time(api):  # noqa: F811
    file = _add(api)["work_id"]
    assert in_queue(api, PORT, file)["ahead"]["keep"] is None
    api.deps.acquire_source = lambda url: None
    new = api.post("/api/novels", json={"url": "https://www.dxmwx.org/book/12345.html"}, headers=PORT).json()["novel_id"]
    assert in_queue(api, PORT, new)["ahead"]["keep"] == 25


def test_what_isnt_offered_is_refused(api, novel):  # noqa: F811
    assert api.put(f"/api/v2/works/{novel}/ahead", json={"chapters": 11}, headers=ALAN).status_code == 400
    assert api.put(f"/api/v2/works/{novel}/ahead", json={"chapters": 0}, headers=ALAN).status_code == 400
    assert api.put("/api/v2/works/nothing/ahead", json={"chapters": 10}, headers=ALAN).status_code == 404
