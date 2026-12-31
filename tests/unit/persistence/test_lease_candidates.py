"""The store only looks at the front of the queue, so it is compared with looking at every job."""

import random

import pytest

from readaloud.base.vocab import Pool, Stage, WorkKind
from readaloud.core.queue import rules
from tests.unit.core.queue_worlds import SqliteWorld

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
