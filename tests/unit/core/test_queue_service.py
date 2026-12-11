"""Queue scenarios with a fake clock, on both an in-memory store and SQLite (step 8)."""

import pytest

from readaloud.base.clock import FakeClock
from readaloud.base.vocab import FailureKind, JobState, Pool, Stage, WorkKind
from readaloud.core.queue import LeaseProblem, QueueService

from .queue_worlds import MemoryWorld, SqliteWorld

LEASES = {"acquire": 300, "translate": 600, "render": 600}


@pytest.fixture(params=["memory", "sqlite"])
def world(request, tmp_path):
    return MemoryWorld() if request.param == "memory" else SqliteWorld(tmp_path / "q.db")


def service(world, clock):
    store = world if isinstance(world, MemoryWorld) else world.store
    return QueueService(store, clock, lease_seconds=LEASES, max_attempts=3)


def _two_works(world):
    world.add_work("A", position=1)
    world.add_work("B", position=2)
    a = [world.add_job(world.add_section("A", n)) for n in (1, 2)]
    b = [world.add_job(world.add_section("B", n)) for n in (1, 2)]
    return a, b


def test_leases_follow_queue_order_and_ordinal(world):
    a, b = _two_works(world)
    q = service(world, FakeClock())
    got = q.lease(Pool.TRANSLATE, "w1", 3)
    assert [g.job_id for g in got] == [a[0], a[1], b[0]]
    assert world.state(a[0]).state is JobState.LEASED
    assert q.lease(Pool.TRANSLATE, "w1", 3)[0].job_id == b[1]
    assert q.lease(Pool.RENDER, "w1", 3) == []


def test_expired_lease_comes_back_then_fails_after_three_attempts(world):
    world.add_work("A", position=1)
    job = world.add_job(world.add_section("A", 1))
    clock = FakeClock()
    q = service(world, clock)
    first = q.lease(Pool.TRANSLATE, "w1", 1)[0]
    clock.advance(seconds=599)
    assert q.lease(Pool.TRANSLATE, "w2", 1) == []                     # still leased
    clock.advance(seconds=1)                                            # 600 s: expired
    second = q.lease(Pool.TRANSLATE, "w2", 1)[0]
    assert second.job_id == job and world.state(job).attempts == 1
    with pytest.raises(LeaseProblem) as e:
        q.complete(first.lease_id)                                      # the crashed worker's late result
    assert e.value.reason == "superseded"
    clock.advance(seconds=600)
    q.lease(Pool.TRANSLATE, "w3", 1)                                     # attempt 2 expires, re-leased
    clock.advance(seconds=600)
    assert q.lease(Pool.TRANSLATE, "w4", 1) == []                      # attempt 3 expired: failed
    assert world.state(job).state is JobState.FAILED and world.state(job).attempts == 3


def test_heartbeat_keeps_a_lease_alive(world):
    world.add_work("A", position=1)
    world.add_job(world.add_section("A", 1))
    clock = FakeClock()
    q = service(world, clock)
    g = q.lease(Pool.TRANSLATE, "w1", 1)[0]
    for _ in range(3):
        clock.advance(seconds=500)
        assert q.heartbeat([g.lease_id, "unknown-lease"]) == [g.lease_id]
    assert q.complete(g.lease_id).id == g.job_id
    assert world.state(g.job_id).state is JobState.DONE
    with pytest.raises(LeaseProblem):
        q.complete(g.lease_id)


def test_late_result_after_expiry_is_refused(world):
    world.add_work("A", position=1)
    world.add_job(world.add_section("A", 1))
    clock = FakeClock()
    q = service(world, clock)
    g = q.lease(Pool.TRANSLATE, "w1", 1)[0]
    clock.advance(seconds=601)
    with pytest.raises(LeaseProblem) as e:
        q.complete(g.lease_id)
    assert e.value.reason == "lease expired"


def test_reorder_applies_to_the_next_lease(world):
    a, b = _two_works(world)
    q = service(world, FakeClock())
    assert q.lease(Pool.TRANSLATE, "w1", 1)[0].job_id == a[0]
    world.reorder(["B", "A"])
    assert [g.job_id for g in q.lease(Pool.TRANSLATE, "w1", 3)] == [b[0], b[1], a[1]]


def test_pause_stops_new_leases_but_inflight_work_finishes(world):
    a, b = _two_works(world)
    q = service(world, FakeClock())
    g = q.lease(Pool.TRANSLATE, "w1", 1)[0]
    world.pause("A")
    assert [x.job_id for x in q.lease(Pool.TRANSLATE, "w1", 5)] == b      # A skipped
    q.complete(g.lease_id)                                                 # A's leased job still finishes
    assert world.state(a[0]).state is JobState.DONE
    world.pause("A", False)
    assert q.lease(Pool.TRANSLATE, "w1", 5)[0].job_id == a[1]


def test_upload_first_section_first(world):
    world.add_work("S", position=1)
    world.add_work("U", kind=WorkKind.UPLOAD_PDF, position=2)
    s1 = world.add_job(world.add_section("S", 1))
    u = [world.add_section("U", n) for n in (1, 2, 3)]
    u1, u2, u3 = (world.add_job(x) for x in u)
    q = service(world, FakeClock())
    got = [g.job_id for g in q.lease(Pool.TRANSLATE, "w1", 5)]
    assert got == [u1, s1]                     # boosted ahead of an earlier work; U2, U3 wait
    world.add_render(u[0])                     # section 1 now has audio
    assert [g.job_id for g in q.lease(Pool.TRANSLATE, "w1", 5)] == [u2, u3]


def test_failures(world):
    world.add_work("A", position=1)
    j1 = world.add_job(world.add_section("A", 1))
    j2 = world.add_job(world.add_section("A", 2))
    q = service(world, FakeClock())
    g1, g2 = q.lease(Pool.TRANSLATE, "w1", 2)
    assert q.fail(g1.lease_id, FailureKind.OOM, "CUDA out of memory")[1] is JobState.PENDING
    assert q.fail(g2.lease_id, FailureKind.PERMANENT, "no text")[1] is JobState.FAILED
    assert world.state(j1).attempts == 1 and "oom" in world.state(j1).last_error
    assert [g.job_id for g in q.lease(Pool.TRANSLATE, "w1", 5)] == [j1]


def test_render_pool_is_separate(world):
    world.add_work("A", position=1)
    s = world.add_section("A", 1)
    world.add_job(s, Stage.RENDER)
    q = service(world, FakeClock())
    assert q.lease(Pool.TRANSLATE, "w1", 5) == []
    assert len(q.lease(Pool.RENDER, "w1", 5)) == 1
