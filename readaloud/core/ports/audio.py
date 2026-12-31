"""SeekableAudio: a finished chapter in a form where every point in time can be found exactly.

Browsers look up a time in a long MP3 in a table of 100 rough entries, and then play from seconds beside it while
claiming to be there. Read-along, "skip to this sentence" and going on where one stopped all need the real place.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Protocol


@dataclass(frozen=True)
class SeekableFile:
    """What to send: ``head``, then ``length`` bytes of the stored file from ``start`` on."""
    head: bytes
    start: int
    length: int
    media_type: str


class SeekableAudio(Protocol):
    def describe(self, path: Path) -> SeekableFile | None:
        """None if this file can't be sent that way; it then goes out as it is."""
        ...
