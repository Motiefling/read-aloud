"""One row of the old chapter list, as the repository returns it (status already derived)."""

from __future__ import annotations

from typing import NamedTuple


class ChapterListing(NamedTuple):
    """A NamedTuple: the 6,500-chapter list builds one per section per request."""
    id: str
    number: int | None
    ordinal: int
    title: str | None
    title_translated: str | None
    status: str                    # old vocabulary (core.legacy.status)
    duration_s: float | None       # latest render
    bytes: int | None
    translate_input_hash: str | None
    speech_prep_input_hash: str | None
