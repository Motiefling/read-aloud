"""Chapters ready ahead of each listener (DESIGN_LOG D42).

A listener's plan says how many chapters to keep ready, and holds the stretch being made now. When half of it is used
up the stretch moves on, so chapters are made in batches. Jobs outside every stretch stay pending: they cost nothing and
never have to be queued again. A work nobody has a plan for is made to the end.
"""

from __future__ import annotations

from dataclasses import dataclass, replace

from ...base.vocab import Stage

SOON, LATER = 0, 1      # Candidate.tier: in somebody's stretch, or the rest of a whole work


@dataclass(frozen=True, slots=True)
class Plan:
    user_id: str
    work_id: str
    keep: int | None            # None = the whole work
    first: int = 1
    through: int = 0
    paused: bool = False
    on_shelf: bool = True
    heard: str | None = None    # the narration (a preset's hash) they hear; None: the work has only one

    @property
    def active(self) -> bool:
        return self.on_shelf and not self.paused


def placed(plan: Plan, place: int, usual: int) -> Plan:
    """The stretch starts at ``place``: the ordinal being heard, 0 before the start."""
    return replace(plan, first=max(place, 1), through=place + (plan.keep or usual))


def moved(plan: Plan, place: int, usual: int) -> Plan:
    """After listening up to ``place``. The same plan while more than half is left."""
    inside = plan.first - 1 <= place <= plan.through
    if inside and plan.through - place > (plan.keep or usual) // 2:
        return plan
    return placed(plan, place, usual)


def more(plan: Plan, place: int, usual: int) -> Plan:
    """The next batch, without waiting until half is used up."""
    return replace(plan, through=max(plan.through, place) + (plan.keep or usual))


def tier(plans: list[Plan], heard: set[str | None], ordinal: int, stage: Stage, narration: str) -> int | None:
    """When a work's job is due: SOON, LATER, or None while no listener is near. ``heard``: the narrations of everybody
    with the work on their shelf. The store does the same in SQL (a test compares them)."""
    if not plans:
        return LATER
    mine = [p for p in plans if p.active and (stage is not Stage.RENDER or p.heard in (None, narration))]
    if any(p.first <= ordinal <= p.through for p in mine):
        return SOON
    if any(p.keep is None for p in mine):
        return LATER
    # A narration nobody hears yet was asked for as a whole.
    return LATER if stage is Stage.RENDER and None not in heard and narration not in heard else None
