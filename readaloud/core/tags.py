"""Tags on a library entry: how they are written, whichever API they come from."""

from __future__ import annotations

from collections.abc import Iterable

MAX_TAGS = 20
MAX_TAG_LENGTH = 40


def clean_tags(raw: Iterable[str]) -> list[str]:
    """Trimmed, lowercased, without empty ones or repeats. Raises ValueError with a message for the user."""
    tags: list[str] = []
    for text in raw:
        tag = " ".join(text.split()).lower()
        if not tag or tag in tags:
            continue
        if len(tag) > MAX_TAG_LENGTH:
            raise ValueError(f"Tags can be at most {MAX_TAG_LENGTH} characters")
        tags.append(tag)
    if len(tags) > MAX_TAGS:
        raise ValueError(f"A novel can have at most {MAX_TAGS} tags")
    return tags


def joined(kept: Iterable[str], more: Iterable[str]) -> list[str]:
    """Two books' tags on one of them: its own stay, and the others are added while there is room."""
    return list(dict.fromkeys([*kept, *more]))[:MAX_TAGS]
