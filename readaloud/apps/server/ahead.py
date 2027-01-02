"""How many chapters each listener wants ready ahead of them (DESIGN_LOG D42; the rules are in core/queue/ahead.py)."""

from __future__ import annotations

from dataclasses import replace

from ...base.models import Work
from ...core.queue.ahead import Plan, more, moved, placed
from .deps import ServerDeps


def _place(s, uid: str, work_id: str) -> int:
    """The ordinal of the chapter they are in; the one before the start if they haven't begun: 0, or the last of the
    skipped chapters (D49)."""
    view = s.library.progress(uid, work_id)
    section = s.works.section(view.progress.section_id) if view else None
    return section.ordinal if section else s.works.before_the_start(work_id)


def placed_again(s, d: ServerDeps, work_id: str, now: str) -> None:
    """The start of the work has moved: for those who haven't begun."""
    for p in s.queue.plans(work_id):
        if s.library.progress(p.user_id, work_id) is None:
            s.queue.save_plan(placed(p, _place(s, p.user_id, work_id), d.ready_ahead), now)


def _plans(s, uid: str, work_id: str) -> tuple[Plan | None, list[Plan]]:
    """(theirs, everybody else's)"""
    plans = s.queue.plans(work_id)
    return next((p for p in plans if p.user_id == uid), None), [p for p in plans if p.user_id != uid]


def usual_plan(s, d: ServerDeps, uid: str, work: Work, now: str) -> Plan:
    """What somebody who chose nothing gets: a file whole, a web novel some chapters at a time."""
    plan = placed(Plan(uid, work.id, None if work.kind.is_upload else d.ready_ahead), _place(s, uid, work.id), d.ready_ahead)
    s.queue.save_plan(plan, now)
    return plan


def rest_first(s, d: ServerDeps, uid: str, work_id: str, now: str) -> None:
    """Before a book that isn't being made goes (back) in the queue: a few chapters of it, not all, unless there is a plan already."""
    entry = s.queue.entry(work_id)
    if (entry is None or entry.paused) and not s.queue.plans(work_id):
        s.library.ensure_user(uid, now)
        s.library.ensure_entry(uid, work_id, now)
        usual_plan(s, d, uid, s.works.get_work(work_id), now)


def choose(s, d: ServerDeps, uid: str, work: Work, now: str, *, keep: int | None = None, whole: bool = False) -> None:
    """Keep this many chapters ready, or make all of it. Neither: go on as they chose before. The book goes in the queue."""
    from .routes.compat.common import ensure_queued      # it imports what imports this

    s.library.ensure_user(uid, now)
    s.library.add_entry(uid, work.id, now)
    mine, _ = _plans(s, uid, work.id)
    if mine is None and keep is None and not whole:
        usual_plan(s, d, uid, work, now)
    else:
        if keep is None and not whole:
            keep = mine.keep
        s.queue.save_plan(placed(Plan(uid, work.id, keep), _place(s, uid, work.id), d.ready_ahead), now)
    ensure_queued(s, d, work.id, now)
    s.queue.set_paused(work.id, False, now)


def pause(s, d: ServerDeps, uid: str, work: Work, now: str) -> None:
    """Theirs alone while somebody else is listening, else the book's."""
    mine, others = _plans(s, uid, work.id)
    if mine is not None:
        s.queue.save_plan(replace(mine, paused=True), now)
    if not any(p.active for p in others) and s.queue.entry(work.id) is not None:
        s.queue.set_paused(work.id, True, now)


def get_more(s, d: ServerDeps, uid: str, work: Work, now: str) -> None:
    mine, _ = _plans(s, uid, work.id)
    entry = s.queue.entry(work.id)
    if mine is None or not mine.active or entry is None or entry.paused:
        choose(s, d, uid, work, now)
    else:
        s.queue.save_plan(more(mine, _place(s, uid, work.id), d.ready_ahead), now)


def listened(s, d: ServerDeps, uid: str, work_id: str, now: str) -> bool:
    """After their place was saved. True if more chapters are due. Somebody who starts on a book that is made for others
    gets a plan too, or they would run out where the others stopped."""
    mine, others = _plans(s, uid, work_id)
    if mine is None and not others:
        return False
    if mine is None:
        usual_plan(s, d, uid, s.works.get_work(work_id), now)
        return True
    plan = moved(mine, _place(s, uid, work_id), d.ready_ahead)
    if plan == mine:
        return False
    s.queue.save_plan(plan, now)
    return plan.active


def hears_another(s, d: ServerDeps, uid: str, work: Work, now: str, *, whole: bool = False) -> None:
    """They changed voice, or asked for all of the one they hear: the chapters near them are due in it."""
    mine, others = _plans(s, uid, work.id)
    if whole and (mine or others):
        s.queue.save_plan(placed(Plan(uid, work.id, None), _place(s, uid, work.id), d.ready_ahead), now)
    elif mine is None and others:
        usual_plan(s, d, uid, work, now)


def state(s, d: ServerDeps, uid: str, work_id: str, waiting: int, book_paused: bool) -> dict:
    """What the queue and the book page say about it. ``waiting``: the chapters that aren't finished."""
    mine, others = _plans(s, uid, work_id)
    counts = s.queue.due_counts(work_id)
    soon, to_do = (0, waiting) if counts is None else counts
    paused = book_paused or bool(mine and mine.paused and not any(p.active for p in others))
    place = _place(s, uid, work_id)
    return {"paused": paused, "to_do": 0 if paused else to_do, "soon": 0 if paused else soon,
            "for_others": not (mine and mine.active) and any(p.active for p in others),
            "ahead": {"keep": mine.keep, "paused": mine.paused or book_paused, "place": place,
                      "ready": s.queue.ready_after(work_id, place, mine.heard, uid)} if mine else None}
