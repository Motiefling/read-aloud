"""Chapters somebody takes out of their own copy of a book, because they are no chapters: an author's note that was posted by
itself (DESIGN_LOG D56). Nothing is deleted: the others with the book keep them, and they can be put back."""

from __future__ import annotations

from ...core.author_notes import Post, likely
from .deps import ServerDeps


class NoChapters(ValueError):
    """What was asked for would leave none, or isn't in this book."""


def overview(s, uid: str, work_id: str) -> dict:
    sections, lengths = s.works.sections(work_id), s.works.lengths(work_id)
    numbering, choices = s.works.numbering([work_id])[work_id], s.library.section_choices(uid, work_id)
    notes = set(likely([Post(x.id, x.title, *lengths[x.id]) for x in sections])) - choices.keys()

    def out(x) -> dict:
        chars, seconds = lengths[x.id]
        return {"section_id": x.id, "number": x.number, **numbering.out(x.number), "ordinal": x.ordinal, "title": x.title,
                "title_translated": x.title_translated, "chars": chars, "duration_s": seconds}
    return {"removed": [out(x) for x in sections if choices.get(x.id)], "suggested": [out(x) for x in sections if x.id in notes]}


def change(s, d: ServerDeps, uid: str, work_id: str, remove: list[str], keep: list[str]) -> None:
    """Puts the work on their shelf: it is their copy that changes."""
    now = d.now()
    every = {x.id for x in s.works.sections(work_id)}
    if not every.issuperset([*remove, *keep]):
        raise NoChapters("That chapter isn’t in this book.")
    s.library.ensure_user(uid, now)
    entry = s.library.add_entry(uid, work_id, now)
    s.library.choose_sections(entry.id, keep, False, now)
    s.library.choose_sections(entry.id, remove, True, now)
    gone = {x for x, removed in s.library.section_choices(uid, work_id).items() if removed}
    if remove and every <= gone:
        raise NoChapters("That would remove every chapter. Remove the book from your shelf instead.")
