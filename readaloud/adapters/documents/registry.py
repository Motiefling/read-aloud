"""Every file format that can be uploaded."""

from __future__ import annotations

from ...core.ports.document import DocumentReader
from .epub import EpubReader
from .mobi import MobiReader


def document_readers() -> tuple[DocumentReader, ...]:
    return (EpubReader(), MobiReader())
