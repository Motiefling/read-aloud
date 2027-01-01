"""The SQLite repositories against a migrated copy of the characterization fixture (step 5)."""

import sqlite3
from dataclasses import replace

import pytest

from readaloud.base.models import Note, Progress, ReplacementRule, StageRecord
from readaloud.base.vocab import JobState, Stage, StageState

LONG, SHORT, PAUSED = "novel-long", "novel-short", "novel-paused"
A, B = "user-a@example.com", "user-b@example.com"
NOW = "2026-12-11 08:00:00"


def test_works_and_sections(store):
    with store.session() as s:
        assert [w.id for w in s.works.list_works()] == [LONG, SHORT, PAUSED]
        assert s.works.get_work("missing") is None
        secs = s.works.sections(LONG)
        assert [x.ordinal for x in secs] == list(range(1, 46)) and secs[0].number == 1
        assert s.works.section_by_number(LONG, 30).id == "ch-novel-long-0030"
        assert s.works.last_section(LONG).number == 45
        assert s.works.find_by_source("funs.me", "https://funs.me/book/1234.html").id == SHORT
        assert s.works.sources(SHORT)[0].added_url == "https://funs.me/book/1234.html"
        rec = s.works.stage_record("ch-novel-long-0001", Stage.TRANSLATE)
        assert rec.state is StageState.DONE and rec.output_key.endswith("chapter_0001.en.txt")
        assert s.works.latest_render("ch-novel-long-0001").audio_key == "legacy/novels/novel-long/chapter_0001.mp3"
        assert len(s.works.latest_renders([x.id for x in s.works.sections(LONG)])) == 20


def test_record_stage_and_save_work_upsert(store):
    with store.session() as s:
        rec = s.works.stage_record("ch-novel-long-0030", Stage.ACQUIRE)
        s.works.record_stage(replace(rec, state=StageState.FAILED, detail={"why": "x"}, updated_at=NOW))
        assert s.works.stage_record("ch-novel-long-0030", Stage.ACQUIRE).detail == {"why": "x"}
        w = s.works.get_work(SHORT)
        s.works.save_work(replace(w, title="Renamed"))
        assert s.works.get_work(SHORT).title == "Renamed"


def test_remove_section_keeps_listened_marks_and_notes(store):
    with store.session() as s:
        s.works.remove_section("ch-novel-long-0003", NOW)
        assert s.works.section_by_number(LONG, 3) is None
        assert any(m.number == 3 for m in s.library.listened(A))
        assert any(n.section_id == "ch-novel-long-0003" for n in s.library.notes_for_work(LONG, A))
        assert s.works.latest_render("ch-novel-long-0003") is None


def test_remove_work_keeps_rules_and_releases_the_url(store):
    with store.session() as s:
        s.works.remove_work(LONG, NOW)
        assert s.works.get_work(LONG) is None
        assert s.works.get_work(LONG, include_removed=True).removed_at == NOW
        assert s.works.find_by_source("ttkan.co", "https://ttkan.co/novel/chapters/long-novel") is None
        assert s.rules.rule(Stage.TRANSLATE, "pre-long-1") is not None
        assert s.library.notes_for_work(LONG, A) == []
        assert s.queue.entry(LONG) is None


def test_library_entries_tags_and_listened(store):
    with store.session() as s:
        assert s.library.tags_by_work(A) == {} and s.works.tags() == {LONG: ["chinese", "cultivation", "light novel"], SHORT: ["chinese", "light novel"],
                                                                            PAUSED: ["light novel"]}
        e = s.library.ensure_entry(B, PAUSED, NOW)
        assert s.library.ensure_entry(B, PAUSED, NOW).id == e.id
        s.library.set_tags(e.id, ["x", "a"])
        assert s.library.entry(B, PAUSED).tags == ("a", "x")
        marks = s.library.listened(A)
        assert [(m.work_id, m.number) for m in marks][:3] == [(LONG, 1), (SHORT, 1), (LONG, 2)]
        s.library.mark_listened(B, LONG, "ch-novel-long-0001", NOW)
        s.library.mark_listened(B, LONG, "ch-novel-long-0001", NOW)
        s.library.unmark_listened(A, LONG, "ch-novel-long-0005")
        assert (LONG, 1) in [(m.work_id, m.number) for m in s.library.listened(B)]
        assert (LONG, 5) not in [(m.work_id, m.number) for m in s.library.listened(A)]


def test_progress_and_settings(store):
    with store.session() as s:
        views = s.library.all_progress(A)
        assert [(v.work_id, v.number) for v in views] == [(LONG, 6), (SHORT, 5)]   # newest first
        p = Progress(entry_id="", section_id="ch-novel-long-0009", position_s=1.0, speed=3.0, updated_at=NOW)
        s.library.save_progress(A, LONG, p, NOW, only_if_absent=True)
        assert s.library.progress(A, LONG).number == 6
        s.library.save_progress(A, LONG, p, NOW)
        assert s.library.progress(A, LONG).number == 9
        assert s.library.settings(A)["playback_speed"] == "2.5"
        s.library.set_setting(A, "hide_read", "false", NOW, only_if_absent=True)
        assert s.library.settings(A)["hide_read"] == "true"
        s.library.set_setting(A, "hide_read", "false", NOW)
        assert s.library.settings(A)["hide_read"] == "false"


def test_notes_visibility_order_and_search(store):
    with store.session() as s:
        assert [n.id for n in s.library.notes_for_work(LONG, A)] == ["note-a-book-private", "note-a-ch3-shared"]
        assert [n.id for n in s.library.notes_for_work(LONG, B)] == ["note-a-ch3-shared", "note-b-ch3-private"]
        assert s.library.search_notes(A, "auction") == [LONG]
        assert s.library.search_notes(B, "100%") == []          # private to 'local'
        assert s.library.search_notes("local", "100%") == [SHORT]
        assert s.library.search_notes("local", "100_") == []      # "_" is literal, not a wildcard for "%"
        assert s.library.search_notes("local", "sure_thing") == [SHORT]
        n = Note(id="n1", work_id=SHORT, author_id="new-user", created_at=NOW, updated_at=NOW, body="b")
        s.library.save_note(n)
        assert s.library.note("n1").body == "b"
        s.library.delete_note("n1")
        assert s.library.note("n1") is None


def test_rules(store):
    with store.session() as s:
        assert [r.id for r in s.rules.rules_for(Stage.SPEECH_PREP, LONG)] == ["post-long-1", "post-global-2", "post-global-1"]
        r = ReplacementRule(id="r1", stage=Stage.TRANSLATE, find_text="a", replace_text="b", created_at=NOW,
                            updated_at=NOW, created_by=A)
        s.rules.save_rule(r)
        assert s.rules.rule(Stage.TRANSLATE, "r1").created_by == A
        assert s.rules.rule(Stage.SPEECH_PREP, "r1") is None
        assert s.rules.delete_rule(Stage.TRANSLATE, "r1") and not s.rules.delete_rule(Stage.TRANSLATE, "r1")


def test_queue_positions_jobs_and_cancel(store):
    with store.session() as s:
        assert [(e.work_id, e.position, e.paused) for e in s.queue.entries()] == [(LONG, 1, False), (PAUSED, 2, True)]
        s.queue.set_positions([PAUSED, LONG], NOW)
        assert [e.work_id for e in s.queue.entries()] == [PAUSED, LONG]
        with pytest.raises(ValueError):
            s.queue.set_positions([LONG], NOW)
    with store.session() as s:
        sec = "ch-novel-long-0042"                                # error: failed job
        assert [j.state for j in s.queue.jobs_for_section(sec)] == [JobState.FAILED]
        s.queue.enqueue(sec, Stage.TRANSLATE, NOW, input_hash="h", config_hash="c")
        assert [j.state for j in s.queue.jobs_for_section(sec)] == [JobState.PENDING]
        assert s.queue.cancel_work(LONG, NOW) == 13 + 8 + 1       # scraped + translated + the retried one
        assert s.queue.active_jobs(sec) == []
        assert len(s.works.sections(LONG)) == 45                   # nothing deleted (bug 1)


def test_session_rolls_back_on_error(store):
    with pytest.raises(RuntimeError):
        with store.session() as s:
            s.works.touch_work(SHORT, NOW)
            raise RuntimeError("boom")
    with store.session() as s:
        assert s.works.get_work(SHORT).updated_at != NOW


def test_foreign_keys_are_enforced(store):
    with pytest.raises(sqlite3.IntegrityError):
        with store.session() as s:
            p = Progress(entry_id="", section_id="no-such-section", updated_at=NOW)
            s.library.save_progress(A, LONG, p, NOW)
