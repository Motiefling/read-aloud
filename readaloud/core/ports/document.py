"""DocumentReader: turns a file someone uploads into a title and chapters. One adapter per format.

A reader gives text as a person would read it: what belongs to the printed page or the file format (running
heads, markup) is gone. What happens to the text afterwards is the same for every format.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol

from ...base.vocab import WorkKind


@dataclass(frozen=True)
class DocumentSection:
    """A paragraph without letters or digits ("* * *") is a scene break: a good place to cut, and not narrated."""
    paragraphs: tuple[str, ...]
    title: str | None = None


@dataclass(frozen=True)
class Document:
    """What the file says about itself. Anything it doesn't say is None."""
    sections: tuple[DocumentSection, ...]
    title: str | None = None
    author: str | None = None
    language: str | None = None      # as the file writes it, e.g. "en-US"
    cover: bytes | None = None
    page_count: int | None = None    # only if the reader is ``paged``


class DocumentError(Exception):
    """The file can't be read. The message is shown to whoever uploaded it."""


class DocumentReader(Protocol):
    id: str
    version: str                     # changes when the same file would give other text
    kind: WorkKind
    extensions: tuple[str, ...]      # what a file picker offers, e.g. (".epub",)
    paged: bool                      # the file has pages of its own, so some of them can be asked for (``PagedReader``)

    def recognizes(self, data: bytes) -> bool:
        """Looks at the content, never at the file's name."""
        ...
    def read(self, data: bytes) -> Document:
        """Raises ``DocumentError``."""
        ...


class PagedReader(DocumentReader, Protocol):
    def count_pages(self, data: bytes) -> int:
        """Raises ``DocumentError``."""
        ...
    def read_pages(self, data: bytes, pages: frozenset[int]) -> Document:
        """Only what begins on these pages (from 1), under the titles it has in the whole file. Raises ``DocumentError``."""
        ...
