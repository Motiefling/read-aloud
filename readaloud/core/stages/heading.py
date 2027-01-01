"""What is said before a chapter's text: its number and title, "Chapter 596: The Big Dipper."

It isn't part of the text. It travels to the narrator as a block of its own, so the blocks of the text, their ids
and the times that read-along finds for them stay as they are."""

from __future__ import annotations

import re
from typing import Sequence

from ...base.models import SectionDoc
from ..titles import split, usable

BLOCK = "title"                 # its block id in the narration
_CHAPTER = re.compile(r"^\W*chapter\s+(\d+)\b\W*", re.I)
_NO_TITLE = "untitled"          # what the sources store when a page has none


def _words(text: str) -> list[str]:
    return re.findall(r"[^\W_]+", text.lower())


def _parts(title: str | None, english: str | None, number: int | None) -> tuple[int | None, str]:
    """(number, title in English). The title's own number counts, not the place in the list: notices between the
    chapters push that on. The place is only said when there is nothing else, or when the title begins with it."""
    own = split(title)[0] if title else None
    text = next((t.strip() for t in (english, title) if t and t.strip().lower() != _NO_TITLE and usable(t.strip())), "")
    if m := _CHAPTER.match(text):
        return int(m.group(1)), text[m.end():]
    if own is None and number is not None and (m := re.match(rf"{number}(?:[.:、]\s*|\s+)(?=\S)", text)):
        return number, text[m.end():]
    return (number if own is None and not text else own), text


def to_say(title: str | None, english: str | None, number: int | None, lines: Sequence[str]) -> str:
    """"" if there is nothing to say, or if the text (``lines``) begins with it already."""
    n, text = _parts(title, english, number)
    begins = _words(lines[0]) if lines else []
    if n is not None and begins[:2] == ["chapter", str(n)]:
        return ""
    words = _words(text)
    if words and _words(" ".join(lines[:3]))[:len(words)] == words:
        text = ""
        if n is None:
            return ""
    said = ": ".join(p for p in ("" if n is None else f"Chapter {n}", text) if p)
    return said + "." if said and (said[-1].isalnum() or said[-1] in ")]\"'”’") else said


def wanted(doc: SectionDoc) -> bool:
    """Files people add have their headings in the text, and what they call a chapter is often only a part."""
    return doc.meta.get("from") != "upload"


def without(sentences: Sequence[dict]) -> list[dict]:
    """A narration's sentences (its alignment file) that are of the text."""
    return [s for s in sentences if s["block_id"] != BLOCK]
