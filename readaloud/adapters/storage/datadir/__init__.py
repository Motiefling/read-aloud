"""Storage on a data directory (today: the shared drive). Section JSON for new output; a
legacy reader serves the old app's text and MP3 files in place, so migration copies nothing."""

from .store import DataDirStore, UnsafeKey
from .legacy import legacy_doc, split_paragraphs

__all__ = ["DataDirStore", "UnsafeKey", "legacy_doc", "split_paragraphs"]
