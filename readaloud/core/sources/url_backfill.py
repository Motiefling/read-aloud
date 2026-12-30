"""Fill in missing chapter addresses from the site's chapter list (sections recovered by
migration 0004 have no source URL, so acquire can't continue past them).

Matching is by chapter number, lined up on the chapters whose address is known: each known
section is found in the list, which gives the offset between its number and its position
(funs.me: position = number, the prologue being entry 0). A missing section takes the entry at
``its number + the offset of the nearest known section below it`` (or above, if none is below).
It stays unmatched, with a reason, when:

- no section of the work has a known address in the list (nothing to line up with);
- the known sections below and above it disagree on the offset (the list has gaps or extra
  entries between them, so the position is ambiguous);
- the position is outside the list, or that entry's address already belongs to another section;
- the section has a title and it doesn't agree with the entry's title. Titles agree when one
  starts with the other (the old scraper cut long titles short); "Untitled" counts as no title.
"""

from __future__ import annotations

from bisect import bisect_left
from dataclasses import dataclass, field
from urllib.parse import urlsplit

from ..ports.source import TocEntry

NO_TITLE = {"", "untitled"}


@dataclass(frozen=True)
class SectionRef:
    section_id: str
    number: int
    title: str | None
    source_ref: str | None


@dataclass
class BackfillPlan:
    filled: list[tuple[str, int, str, str]] = field(default_factory=list)     # id, number, url, list title
    unmatched: list[tuple[str, int, str]] = field(default_factory=list)       # id, number, reason
    anchors: int = 0
    offsets: list[int] = field(default_factory=list)


def url_key(url: str) -> str:
    """Addresses compare by path: the same chapter may be stored under a site alias."""
    return urlsplit(url.strip()).path.rstrip("/")


def titles_agree(ours: str | None, theirs: str) -> bool:
    a, b = (ours or "").strip(), (theirs or "").strip()
    if a.lower() in NO_TITLE or not b:
        return True
    return a == b or (len(a) >= 4 and b.startswith(a)) or (len(b) >= 4 and a.startswith(b))


def plan_backfill(sections: list[SectionRef], toc: list[TocEntry]) -> BackfillPlan:
    plan = BackfillPlan()
    pos = {}
    for i, e in enumerate(toc):
        pos.setdefault(url_key(e.url), i)
    anchors = sorted((s.number, pos[url_key(s.source_ref)]) for s in sections
                     if s.source_ref and url_key(s.source_ref) in pos)
    plan.anchors = len(anchors)
    plan.offsets = sorted({i - n for n, i in anchors})
    used = {url_key(s.source_ref) for s in sections if s.source_ref}
    numbers = [n for n, _ in anchors]
    for s in sorted((s for s in sections if not s.source_ref), key=lambda s: s.number):
        if not anchors:
            plan.unmatched.append((s.section_id, s.number, "no chapter of this work has a known address in the list"))
            continue
        k = bisect_left(numbers, s.number)
        below = anchors[k - 1] if k > 0 else None
        above = anchors[k] if k < len(anchors) else None
        if below and above and (below[1] - below[0]) != (above[1] - above[0]):
            plan.unmatched.append((s.section_id, s.number,
                                   f"chapters {below[0]} and {above[0]} disagree on the list position"))
            continue
        n0, i0 = below or above
        i = i0 + (s.number - n0)
        if not 0 <= i < len(toc):
            plan.unmatched.append((s.section_id, s.number, f"position {i} is outside the list ({len(toc)} entries)"))
            continue
        e = toc[i]
        if url_key(e.url) in used:
            plan.unmatched.append((s.section_id, s.number, f"list entry {i} already belongs to another chapter"))
            continue
        if not titles_agree(s.title, e.title):
            plan.unmatched.append((s.section_id, s.number, f"title {s.title!r} differs from the list's {e.title!r}"))
            continue
        used.add(url_key(e.url))
        plan.filled.append((s.section_id, s.number, e.url, e.title))
    return plan
