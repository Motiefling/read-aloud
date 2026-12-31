"""Rules for uploaded files: when two uploads are the same work, which language a file is in, and how its text
becomes chapters. No file formats in here (``core.ports.document``)."""

from __future__ import annotations

import math
import re
from pathlib import PurePosixPath

from ..base.ids import content_hash
from .ports.document import Document, DocumentError, DocumentSection
from .validation.patterns import ideograph_count

SOURCE = "upload"                    # work_sources.source of every uploaded file
_CHINESE_SHARE = 0.2                 # of the characters: a paper that quotes Chinese stays far below
_LANGUAGES = {"en": "English", "zh": "Chinese", "fr": "French", "de": "German", "es": "Spanish", "it": "Italian",
              "ja": "Japanese", "ko": "Korean", "pt": "Portuguese", "ru": "Russian", "nl": "Dutch", "la": "Latin"}


def identities(file_hash: str, user_id: str) -> tuple[str, str]:
    """The names a file can be known by. The first is the file's own, so a book shared to the catalog is found again
    by everyone. The second is used when that one is taken by somebody's private upload: this user then gets a work of
    their own, and nothing tells them that the other exists."""
    return file_hash, content_hash([file_hash, user_id])


def language_of(doc: Document, supported: tuple[str, ...]) -> str:
    """The text decides whether it is Chinese, since many files name the wrong language or none."""
    sample = "".join(p for s in doc.sections for p in s.paragraphs)[:200_000]
    if ideograph_count(sample) > len(sample) * _CHINESE_SHARE:
        lang = "ja" if re.search("[ぁ-ヿ]{2}", sample) else "zh"
    else:
        said = (doc.language or "").lower().replace("_", "-").split("-")[0]
        said = {"eng": "en", "fre": "fr", "fra": "fr", "ger": "de", "deu": "de", "spa": "es", "ita": "it"}.get(said, said)
        lang = said if said in _LANGUAGES and said not in ("zh", "ja", "ko") else "en"
    if lang not in supported:
        raise DocumentError(f"This book is in {_LANGUAGES[lang]}. Only books in "
                            f"{' or '.join(_LANGUAGES.get(x, x) for x in supported)} can be added so far.")
    return lang


def _parts(section: DocumentSection, max_chars: int) -> list[DocumentSection]:
    total = sum(map(len, section.paragraphs))
    if total <= max_chars:
        return [section]
    even = total / math.ceil(total / max_chars)      # equal parts, not a full one and a scrap
    parts: list[list[str]] = [[]]
    size = 0
    for p in section.paragraphs:
        if parts[-1] and size + len(p) / 2 > even:
            parts.append([])
            size = 0
        parts[-1].append(p)
        size += len(p)
    name = section.title
    return [DocumentSection(tuple(ps), f"{name}, part {i}" if name else f"Part {i}") for i, ps in enumerate(parts, 1)]


def chapters_of(doc: Document, max_chars: int) -> list[DocumentSection]:
    """The sections with something to read, the longest ones cut between paragraphs: one chapter is one audio file."""
    out = []
    for s in doc.sections:
        kept = tuple(line for p in s.paragraphs if (line := " ".join(p.split())) and any(c.isalnum() for c in line))
        if kept:
            out += _parts(DocumentSection(kept, s.title), max_chars)
    if not out:
        raise DocumentError("No text to read was found in this file.")
    return out


def title_of(doc: Document, filename: str) -> str:
    if doc.title and doc.title.strip():
        return doc.title.strip()[:300]
    stem = PurePosixPath(filename.replace("\\", "/")).stem.replace("_", " ")
    return " ".join(stem.split())[:300] or "Untitled book"
