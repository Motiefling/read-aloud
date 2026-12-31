"""Every kind of file that can be uploaded."""

from __future__ import annotations

import importlib.util
import logging

from ...base.config import UploadSettings
from ...core.ports.document import DocumentReader
from .epub import EpubReader
from .mobi import MobiReader

log = logging.getLogger(__name__)


def document_readers(cfg: UploadSettings = UploadSettings()) -> tuple[DocumentReader, ...]:
    readers: list[DocumentReader] = [EpubReader(), MobiReader()]
    if importlib.util.find_spec("pymupdf") is not None:
        from .pdf.reader import PdfReader
        readers.insert(1, PdfReader(cfg.pdf, cfg.max_chapter_chars))
    else:
        log.warning("PDF files can't be added: PyMuPDF isn't installed (pip install \"pymupdf>=1.24,<2\")")
    return tuple(readers)
