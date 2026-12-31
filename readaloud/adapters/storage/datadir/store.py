"""SectionStore on a data directory. Keys map to paths under ``root``; ``legacy/<path>``
maps to ``root/<path>`` (where the old app wrote it). A key can never leave ``root``."""

from __future__ import annotations

import json
import os
import shutil
from pathlib import Path, PurePosixPath

from ....base.models import SectionDoc
from . import codec
from .legacy import legacy_doc

LEGACY = "legacy/"


class UnsafeKey(ValueError):
    pass


class DataDirStore:
    def __init__(self, root: Path | str) -> None:
        self.root = Path(root)

    # ---------------- keys ----------------
    def doc_key(self, work_id: str, section_id: str) -> str:
        return f"sections/{work_id}/{section_id}.json"

    def audio_key(self, work_id: str, section_id: str, preset_hash: str) -> str:
        return f"audio/{work_id}/{section_id}/{preset_hash.replace(':', '-')}.mp3"

    def cover_key(self, work_id: str, kind: str) -> str:
        return f"covers/{work_id}.{kind}"

    def upload_key(self, work_id: str, extension: str) -> str:
        return f"uploads/{work_id}{extension}"

    def path(self, key: str) -> Path:
        rel = key[len(LEGACY):] if key.startswith(LEGACY) else key
        rel = rel.replace("\\", "/")
        p = PurePosixPath(rel)
        if not rel or p.is_absolute() or ".." in p.parts or ":" in p.parts[0]:
            raise UnsafeKey(f"storage key escapes the data dir: {key!r}")
        return self.root.joinpath(*p.parts)

    def local_path(self, key: str) -> Path | None:
        return self.path(key)

    # ---------------- bytes and text ----------------
    def exists(self, key: str) -> bool:
        return self.path(key).is_file()

    def read_bytes(self, key: str) -> bytes | None:
        p = self.path(key)
        return p.read_bytes() if p.is_file() else None

    def read_text(self, key: str) -> str | None:
        """The file's exact text (UTF-8, line endings untouched)."""
        data = self.read_bytes(key)
        return data.decode("utf-8") if data is not None else None

    def write_bytes(self, key: str, data: bytes) -> int:
        p = self.path(key)
        p.parent.mkdir(parents=True, exist_ok=True)
        tmp = p.with_name(p.name + ".tmp")
        tmp.write_bytes(data)
        os.replace(tmp, p)
        return len(data)

    def delete(self, key: str) -> bool:
        p = self.path(key)
        if p.is_file():
            p.unlink()
            return True
        return False

    def delete_prefix(self, prefix: str) -> None:
        p = self.path(prefix.rstrip("/"))
        if p.is_dir():
            shutil.rmtree(p)

    # ---------------- section documents ----------------
    def read_doc(self, work_id: str, section_id: str) -> SectionDoc | None:
        text = self.read_text(self.doc_key(work_id, section_id))
        return codec.from_dict(json.loads(text)) if text is not None else None

    def load_doc(self, work_id: str, section_id: str, ordinal: int, *, source_key: str | None,
                 translation_key: str | None, source_lang: str, target_lang: str) -> SectionDoc | None:
        """The section document if one was written, else one built from the old app's text
        files (decision 5: written lazily, the next time a stage stores output)."""
        doc = self.read_doc(work_id, section_id)
        if doc is not None:
            return doc
        zh = self.read_text(source_key) if source_key else None
        if zh is None:
            return None
        en = self.read_text(translation_key) if translation_key else None
        return legacy_doc(work_id, section_id, ordinal, zh, en, source_lang=source_lang, target_lang=target_lang)

    def write_doc(self, doc: SectionDoc) -> str:
        self.write_bytes(self.doc_key(doc.work_id, doc.section_id), codec.dumps(doc).encode("utf-8"))
        return codec.doc_hash(doc)
