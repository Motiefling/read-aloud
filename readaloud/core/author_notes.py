"""Which chapters are probably no chapters at all: an author's note, or a notice that a chapter is late, posted by itself
(DESIGN_LOG D56). Only a suggestion: prologues and side stories have no number either, so somebody decides."""

from __future__ import annotations

import re
from dataclasses import dataclass
from statistics import median

from .numbering import said

SHORT = 0.35        # of the book's usual chapter
SHORT_TITLED = 0.5  # enough if the title is telling too
ENOUGH = 10         # chapters of a known length, before there is a usual one
# What such posts are called. Each of these is also found in the titles of real chapters ("Kneel and apologize!").
_TELLING = re.compile(
    r"请假|請假|请个假|請個假|感言|通知|公告|说明|說明|停更|断更|斷更|更新|单章|單章|题外话|題外話|作者|致读者|致讀者|抱歉|致歉|道歉|不好意思|新书|新書|上架|完本|完结|完結"
    r"|\bauthor|\ba/n\b|\bnotice\b|\bannounce|\bhiatus\b|\bupdates?\b|\bschedule\b", re.IGNORECASE)
# Parts of the story that have no number, and are often short.
_STORY = re.compile(r"序|楔子|引子|番外|外传|外傳|尾声|尾聲|后记|後記|终章|終章|\bprologue\b|\bepilogue\b|\bafterword\b|\binterlude\b|\bside story\b|\bextra\b", re.IGNORECASE)


@dataclass(frozen=True, slots=True)
class Post:
    section_id: str
    title: str | None
    chars: int | None = None     # how long it is, if that is known: in the original text
    seconds: float | None = None # or read aloud


def likely(posts: list[Post]) -> list[str]:
    """The sections of a book with two of three signs: no number in the title where most say one, a telling title, and much shorter
    than the others."""
    usual = [_usual([p.chars for p in posts]), _usual([p.seconds for p in posts])]
    counted = sum(said(p.title) is not None for p in posts) * 2 > len(posts)
    return [p.section_id for p in posts if _is_note(p, usual, counted)]


def _usual(sizes: list[float | None]) -> float | None:
    known = [x for x in sizes if x]
    return median(known) if len(known) >= ENOUGH else None


def _is_note(p: Post, usual: list[float | None], counted: bool) -> bool:
    title = p.title or ""
    share = next((size / of for size, of in zip((p.chars, p.seconds), usual) if size and of), 1.0)
    unnumbered = counted and said(title) is None and not _STORY.search(title)
    telling = _TELLING.search(title) is not None
    return telling and (unnumbered or share < SHORT_TITLED) or unnumbered and share < SHORT
