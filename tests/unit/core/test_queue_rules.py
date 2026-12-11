from readaloud.base.vocab import FailureKind, JobState, Stage, WorkKind
from readaloud.core.ports.queue import Candidate
from readaloud.core.queue.rules import boost_for, eligible, on_expiry, on_failure, pick


def C(job, *, pos=1, ordinal=1, kind=WorkKind.WEB_SERIAL, paused=False, first_done=False, hint=0,
      stage=Stage.TRANSLATE, created="2026-01-01 00:00:00"):
    return Candidate(job_id=job, section_id=job, work_id=f"w{pos}", stage=stage, attempts=0, created_at=created,
                     position=pos, paused=paused, work_kind=kind, ordinal=ordinal, first_section_done=first_done,
                     priority_hint=hint)


def test_queue_order_then_ordinal():
    assert [c.job_id for c in pick([C("b2", pos=2), C("a3", ordinal=3), C("a1"), C("a2", ordinal=2)], 3)] == ["a1", "a2", "a3"]


def test_paused_works_are_skipped():
    assert [c.job_id for c in pick([C("a", paused=True), C("b", pos=2)], 5)] == ["b"]


def test_upload_boost_and_first_section_first():
    up = WorkKind.UPLOAD_EPUB
    assert boost_for(up, 1) == 1 and boost_for(up, 2) == 0 and boost_for(WorkKind.WEB_SERIAL, 1) == 0
    cands = [C("serial", pos=1), C("up1", pos=5, kind=up, hint=1), C("up2", pos=5, ordinal=2, kind=up)]
    assert [c.job_id for c in pick(cands, 5)] == ["up1", "serial"]          # up2 waits for section 1's audio
    assert not eligible(C("up2", ordinal=2, kind=up))
    assert eligible(C("up2", ordinal=2, kind=up, first_done=True))
    assert eligible(C("up2r", ordinal=2, kind=up, stage=Stage.RENDER))      # only translation waits


def test_expiry_and_failure_counting():
    assert on_expiry(0, 3) == (JobState.PENDING, 1)
    assert on_expiry(2, 3) == (JobState.FAILED, 3)
    assert on_failure(FailureKind.PERMANENT, 0, 3) == (JobState.FAILED, 1)
    assert on_failure(FailureKind.RETRYABLE, 0, 3) == (JobState.PENDING, 1)
    assert on_failure(FailureKind.OOM, 2, 3) == (JobState.FAILED, 3)
