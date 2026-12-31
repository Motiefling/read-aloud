"""Text and audio storage, addressed by storage keys (never file paths).

Keys: ``sections/<work>/<section>.json`` (section documents),
``audio/<work>/<section>/<preset hash>.mp3`` (new renders), ``covers/<work>.<type>``,
``uploads/<work><extension>`` (files people added), and ``legacy/<path>`` for files
the old app wrote (``legacy/novels/<id>/chapter_0001.zh.txt``), served in place.
"""

from __future__ import annotations

from pathlib import Path
from typing import Protocol

from ...base.models import SectionDoc


class SectionStore(Protocol):
    def read_doc(self, work_id: str, section_id: str) -> SectionDoc | None: ...
    def write_doc(self, doc: SectionDoc) -> str: ...                 # returns the content hash
    def load_doc(self, work_id: str, section_id: str, ordinal: int, *, source_key: str | None,
                 translation_key: str | None, source_lang: str, target_lang: str) -> SectionDoc | None: ...
    def doc_key(self, work_id: str, section_id: str) -> str: ...
    def audio_key(self, work_id: str, section_id: str, preset_hash: str) -> str: ...
    def upload_key(self, work_id: str, extension: str) -> str: ...    # the file as it was uploaded
    def cover_key(self, work_id: str, kind: str) -> str: ...          # kind: jpg, png, webp, gif
    def exists(self, key: str) -> bool: ...
    def read_text(self, key: str) -> str | None: ...                 # exact text, no newline translation
    def read_bytes(self, key: str) -> bytes | None: ...
    def write_bytes(self, key: str, data: bytes) -> int: ...
    def delete(self, key: str) -> bool: ...
    def delete_prefix(self, prefix: str) -> None: ...
    def local_path(self, key: str) -> Path | None: ...               # for streaming responses; None if not local
