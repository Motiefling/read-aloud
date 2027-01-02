"""The store only looks at the front of the queue, so it is compared with looking at every job."""

import random
from dataclasses import replace

import pytest

from readaloud.adapters.persistence.sqlite.library_repo import SqliteLibraryRepository
from readaloud.base.vocab import Pool, Stage, WorkKind
from readaloud.core.queue import rules
from readaloud.core.queue.ahead import Plan, tier
from tests.unit.core.queue_worlds import T0, SqliteWorld

UPLOAD = next(k for k in WorkKind if k.is_upload)


@pytest.mark.parametrize("seed", range(12))
def test_the_same_jobs_are_picked_as_when_looking_at_all_of_them(tmp_path, seed):
    r = random.Random(seed)
    world = SqliteWorld(tmp_path / "q.db")
    for position, w in enumerate(r.sample("abcdefgh", 8), 1):
        world.add_work(w, kind=r.choice([WorkKind.WEB_SERIAL, UPLOAD]), position=position, paused=r.random() < 0.2)
        for ordinal in range(1, r.randint(1, 9)):
            section = world.add_section(w, ordinal)
            for stage in r.sample([Stage.TRANSLATE, Stage.SPEECH_PREP, Stage.RENDER], r.randint(0, 2)):
                world.add_job(section, stage)
            if r.random() < 0.3:
                world.add_render(section)
    for pool in Pool:
        everything = [c for (w,) in world.con.execute("SELECT work_id FROM queue_order WHERE NOT paused").fetchall()
                      for c in world.store._pending(w, pool)]
        pending = world.con.execute(
            "SELECT COUNT(*) FROM jobs j JOIN sections s ON s.id = j.section_id JOIN queue_order q ON q.work_id = s.work_id "
            "WHERE j.pool = ? AND j.state = 'pending' AND NOT q.paused", (pool.value,)).fetchone()[0]
        assert len(everything) == pending
        for limit in (1, 2, 5, 20):
            assert rules.pick(world.store.lease_candidates(pool, limit), limit) == rules.pick(everything, limit)


def test_a_long_queue_is_not_read_to_the_end(tmp_path):
    world = SqliteWorld(tmp_path / "q.db")
    for position, w in enumerate("abc", 1):
        world.add_work(w, position=position)
        for ordinal in range(1, 40):
            world.add_job(world.add_section(w, ordinal))
    assert [c.section_id for c in world.store.lease_candidates(Pool.TRANSLATE, 3)] == ["a-s1", "a-s2", "a-s3"]


def test_a_long_upload_is_not_read_to_the_end(tmp_path):
    world = SqliteWorld(tmp_path / "q.db")
    for position, w in enumerate("ab", 1):
        world.add_work(w, kind=UPLOAD, position=position)
        for ordinal in range(1, 40):
            world.add_job(world.add_section(w, ordinal))
    ids = lambda limit: [c.section_id for c in world.store.lease_candidates(Pool.TRANSLATE, limit)]
    assert ids(5) == ["a-s1", "b-s1"]                       # the others wait for the first section's audio
    world.add_render("a-s1")
    assert ids(5) == ["a-s1", "b-s1", "a-s2", "a-s3", "a-s4", "a-s5", "a-s6"]


@pytest.mark.parametrize("seed", range(30))
def test_chapters_ahead_of_listeners_follow_the_rule(tmp_path, seed):
    """The conditions in SQL against ``ahead.tier``, with listeners who have, lack or paused a plan, in two voices."""
    r = random.Random(seed)
    world = SqliteWorld(tmp_path / "q.db")
    library = SqliteLibraryRepository(world.con)
    for voice in ("bella", "adam", "emma"):
        world.con.execute("INSERT INTO voice_presets (hash, name, body, created_at) VALUES (?, ?, '{}', ?)", (voice, voice, T0))
    for position, w in enumerate(r.sample("abcdef", 6), 1):
        world.add_work(w, kind=r.choice([WorkKind.WEB_SERIAL, UPLOAD]), position=position, paused=r.random() < 0.1)
        for ordinal in range(1, 13):
            section = world.add_section(w, ordinal)
            asked = int(r.random() < 0.05)
            if r.random() < 0.5:
                world.store.enqueue(section, Stage.TRANSLATE, T0, input_hash="h", config_hash="c", priority_hint=asked)
            for voice in r.sample(["bella", "adam", "emma"], r.randint(0, 2)):
                world.store.enqueue(section, Stage.RENDER, T0, render_key=voice, input_hash="h", config_hash="c", priority_hint=asked)
        if r.random() < 0.5:
            world.add_render(f"{w}-s1")
        for user in ("alan", "port"):
            if r.random() < 0.7:
                library.add_entry(user, w, T0)
                if r.random() < 0.8:
                    library.choose_narration(user, w, r.choice(["bella", "adam"]))
                if r.random() < 0.7:
                    first = r.randint(1, 12)
                    world.store.save_plan(Plan(user, w, r.choice([None, 3, 5]), first, first + r.randint(0, 5), r.random() < 0.2), T0)
                if r.random() < 0.15:
                    library.remove_entry(user, w, T0)
    keys = dict(world.con.execute("SELECT id, render_key FROM jobs").fetchall())
    for pool in (Pool.TRANSLATE, Pool.RENDER):
        everything = []
        for (w,) in world.con.execute("SELECT work_id FROM queue_order WHERE NOT paused").fetchall():
            plans, heard = world.store.plans(w), library.narrations_heard(w)
            everything += [replace(c, tier=tier(plans, heard, c.ordinal, c.stage, keys[c.job_id])) for c in world.store._pending(w, pool)]
        for limit in (1, 4, 100):
            found, wanted = (rules.pick(cs, limit) for cs in (world.store.lease_candidates(pool, limit), everything))
            assert [c.job_id for c in found] == [c.job_id for c in wanted]
    for (w,) in world.con.execute("SELECT work_id FROM queue_order").fetchall():
        plans, heard = world.store.plans(w), library.narrations_heard(w)
        tiers = [(c.section_id, 0 if c.priority_hint > 0 else tier(plans, heard, c.ordinal, c.stage, keys[c.job_id])) for p in (Pool.TRANSLATE, Pool.RENDER) for c in world.store._pending(w, p)]
        assert world.store.due_counts(w) == ((len({x for x, t in tiers if t == 0}), len({x for x, t in tiers if t is not None})) if plans else None)


@pytest.mark.parametrize("seed", range(20))
def test_what_every_listener_removed_is_left_out(tmp_path, seed):
    """The condition in SQL against counting it by hand (D56)."""
    r = random.Random(seed)
    world = SqliteWorld(tmp_path / "q.db")
    library = SqliteLibraryRepository(world.con)
    expected = set()
    for position, w in enumerate("abc", 1):
        world.add_work(w, position=position)
        sections = [world.add_section(w, n) for n in range(1, 9)]
        listeners = []
        for user in ("alan", "port", "guest"):
            if r.random() < 0.6:
                entry = library.add_entry(user, w, T0)
                gone = set(r.sample(sections, r.randint(0, 7)))
                library.choose_sections(entry.id, sections, False, T0)
                library.choose_sections(entry.id, sorted(gone), True, T0)
                if r.random() < 0.25:
                    library.remove_entry(user, w, T0)          # not on their shelf any more: they don't count
                else:
                    listeners.append(gone)
        for section in sections:
            world.add_job(section)
        expected |= set(sections) - (set.intersection(*listeners) if listeners else set())
    assert {c.section_id for c in world.store.lease_candidates(Pool.TRANSLATE, 100)} == expected
    counts = world.works.status_counts(list("abc"), wanted=True)
    assert sum(sum(c.values()) for c in counts.values()) == len(expected)


def test_a_chapter_asked_for_doesnt_make_the_question_slow(tmp_path):
    """Counted in SQLite's steps. Without a named index it read all waiting jobs for each chapter of the book: 20 million here."""
    w = SqliteWorld(tmp_path / "q.db")
    con = w.con
    con.execute("BEGIN")
    w.add_work("w", position=1)
    con.executemany("INSERT INTO sections (id, work_id, ordinal, number, created_at) VALUES (?, 'w', ?, ?, ?)", [(f"w-{n}", n, n, T0) for n in range(1, 2001)])
    con.executemany("INSERT INTO jobs (id, section_id, stage, pool, state, input_hash, config_hash, priority_hint, created_at, updated_at) "
                    "VALUES (?, ?, 'translate', 'translate', 'pending', 'h', 'h', ?, ?, ?)", [(f"j-{n}", f"w-{n}", int(n == 1900), T0, T0) for n in range(1, 2001)])
    con.execute("COMMIT")
    steps = []
    con.set_progress_handler(lambda: steps.append(1) and None, 1000)
    found = w.store.lease_candidates(Pool.TRANSLATE, 1)
    con.set_progress_handler(None, 0)
    assert found[0].section_id == "w-1900"
    assert len(steps) < 100, f"{len(steps)} thousand steps"


def test_jobs_in_a_voice_the_worker_cannot_narrate_do_not_use_up_the_limit(tmp_path):
    world = SqliteWorld(tmp_path / "q.db")
    for position, w in enumerate("ab", 1):
        world.add_work(w, position=position)
        for ordinal in range(1, 5):
            world.add_job(world.add_section(w, ordinal), Stage.RENDER)
    world.con.execute("UPDATE jobs SET render_key = 'odd' WHERE section_id LIKE 'a-%'")
    world.con.execute("UPDATE jobs SET priority_hint = 1 WHERE section_id = 'a-s1'")
    ids = lambda without: [c.section_id for c in rules.pick(world.store.lease_candidates(Pool.RENDER, 2, without), 2)]
    assert ids(()) == ["a-s1", "a-s2"] and ids(["odd", "other"]) == ["b-s1", "b-s2"]
