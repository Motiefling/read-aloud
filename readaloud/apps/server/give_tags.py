"""Putting the tags a book gets by itself on it (``core.given_tags``)."""

from __future__ import annotations

from collections.abc import Iterable

from ...core.tags import joined


def give_tags(s, work_id: str, tags: Iterable[str]) -> None:
    """Each tag only once per book, so one that somebody took off stays off. Typed tags are never pushed out."""
    new = [t for t in tags if t not in s.works.given_tags(work_id).get(work_id, ())]
    if new:
        s.works.set_tags(work_id, joined(s.works.tags(work_id).get(work_id, []), new))
        s.works.note_given(work_id, new)
