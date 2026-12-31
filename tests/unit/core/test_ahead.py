"""Chapters ready ahead of each listener (DESIGN_LOG D42)."""

import pytest

from readaloud.base.vocab import Stage
from readaloud.core.queue.ahead import LATER, SOON, Plan, more, moved, placed, tier

T, R = Stage.TRANSLATE, Stage.RENDER


def _stretch(plan):
    return plan.first, plan.through


def test_a_stretch_moves_on_when_half_of_it_is_used_up():
    plan = placed(Plan("u", "w", 10), 0, 25)
    assert _stretch(plan) == (1, 10)
    for place in range(1, 5):
        assert moved(plan, place, 25) is plan, "six or more are left"
    assert _stretch(moved(plan, 5, 25)) == (5, 15)


def test_jumping_starts_a_stretch_there_and_makes_nothing_in_between():
    plan = placed(Plan("u", "w", 10), 40, 25)
    assert _stretch(moved(plan, 500, 25)) == (500, 510)
    assert _stretch(moved(plan, 3, 25)) == (3, 13)


def test_more_adds_a_batch_and_listening_doesnt_take_it_back():
    plan = more(placed(Plan("u", "w", 10), 0, 25), 2, 25)
    assert _stretch(plan) == (1, 20)
    assert moved(plan, 10, 25) is plan


def test_when_jobs_are_due():
    near = Plan("a", "w", 10, first=5, through=15, heard="bella")
    heard = {"bella", "adam"}
    assert tier([], heard, 900, T, "") == LATER, "a work without plans is made to the end"
    assert tier([near], heard, 15, T, "") == SOON
    assert tier([near], heard, 16, T, "") is None
    assert tier([near], heard, 10, R, "bella") == SOON
    assert tier([near], heard, 10, R, "adam") is None, "another listener's voice waits for that listener"
    assert tier([near], heard, 10, R, "emma") == LATER, "nobody hears it yet: asked for as a whole"
    whole = Plan("b", "w", None, first=1, through=25, heard="adam")
    assert [tier([near, whole], heard, n, T, "") for n in (3, 15, 26)] == [SOON, SOON, LATER]


@pytest.mark.parametrize("change", [{"paused": True}, {"on_shelf": False}])
def test_somebody_who_stopped_gets_nothing_and_starts_nothing(change):
    assert tier([Plan("a", "w", None, 1, 25, **change)], {None}, 1, T, "") is None
