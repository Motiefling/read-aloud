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
