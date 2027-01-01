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
_STUB, _UNTITLED_STUB = 100, 500       # characters: shorter sections open the next chapter,
_USUAL = 20                           # if the book's usual one is this many times as long (a quarter of it, without a title)
_SCENE_NEAR = 0.2                    # of a part: how far a cut moves to fall on a scene break
_CHINESE_SHARE = 0.2                 # of the characters: a paper that quotes Chinese stays far below
_LANGUAGES = {"en": "English", "zh": "Chinese", "fr": "French", "de": "German", "es": "Spanish", "it": "Italian",
              "ja": "Japanese", "ko": "Korean", "pt": "Portuguese", "ru": "Russian", "nl": "Dutch", "la": "Latin"}


def identities(file_hash: str, user_id: str, reader: str = "", version: str = "1", part: str = "") -> tuple[str, str]:
    """The names a file can be known by. The first is the file's own, so a book shared to the catalog is found again
    by everyone. The second is used when that one is taken by somebody's private upload: this user then gets a work of
    their own, and nothing tells them that the other exists. A newer
    reader gives a file a new name: adding it again then makes a new book, instead of finding the one it cut worse. So does a ``part`` of it."""
    if version != "1":
        file_hash = content_hash([file_hash, reader, version])
    if part:
        file_hash = content_hash([file_hash, part])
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
    if (why := unsupported(lang, supported)) is not None:
        raise DocumentError(why)
    return lang


def unsupported(lang: str, supported: tuple[str, ...]) -> str | None:
    """Why a book in this language can't be added, in words for whoever wants to. None: it can."""
    if lang in supported:
        return None
    return (f"This book is in {_LANGUAGES.get(lang, 'another language')}. Only books in "
            f"{' or '.join(_LANGUAGES.get(x, x) for x in supported)} can be added so far.")


def _is_break(paragraph: str) -> bool:
    return not any(c.isalnum() for c in paragraph)


def _cuts(paragraphs: tuple[str, ...], max_chars: int) -> list[int]:
    """Where to cut a long section: into about equal parts, not full ones and a scrap, at a scene break if one is near."""
    before = [0]
    for p in paragraphs:
        before.append(before[-1] + (0 if _is_break(p) else len(p)))
    even = before[-1] / math.ceil(before[-1] / max_chars)
    scenes = [i for i, p in enumerate(paragraphs) if _is_break(p)]
    cuts: list[int] = []
    for n in range(1, round(before[-1] / even)):
        def off(i: int) -> float:
            return abs(before[i] - n * even)
        near = [i for i in scenes if off(i) <= even * _SCENE_NEAR]
        best = min(near or range(1, len(paragraphs)), key=off, default=0)
        if best > (cuts[-1] if cuts else 0):
            cuts.append(best)
    return cuts


def parts(section: DocumentSection, max_chars: int) -> list[DocumentSection]:
    total = sum(len(p) for p in section.paragraphs if not _is_break(p))
    cuts = _cuts(section.paragraphs, max_chars) if total > max_chars else []
    cut = [section.paragraphs[a:b] for a, b in zip([0, *cuts], [*cuts, len(section.paragraphs)])]
    cut = [spoken for ps in cut if (spoken := tuple(p for p in ps if not _is_break(p)))]
    if len(cut) == 1:
        return [DocumentSection(cut[0], section.title)]
    name = section.title
    return [DocumentSection(ps, f"{name}, part {i}" if name else f"Part {i}") for i, ps in enumerate(cut, 1)]


def _size(section: DocumentSection) -> int:
    return sum(map(len, section.paragraphs))


def _join(a: DocumentSection, b: DocumentSection) -> DocumentSection:
    only_a_title = a.title and " ".join(a.paragraphs) == a.title
    return DocumentSection(a.paragraphs + b.paragraphs, b.title or (a.title if only_a_title else None))


def _without_stubs(sections: list[DocumentSection]) -> list[DocumentSection]:
    """A dedication of two seconds is no chapter: it opens the next one."""
    usual = sorted(map(_size, sections))[len(sections) // 2]
    titled, untitled = min(_STUB, usual / _USUAL), min(_UNTITLED_STUB, usual / 4)
    out: list[DocumentSection] = []
    waiting: DocumentSection | None = None
    for s in sections:
        s = _join(waiting, s) if waiting else s
        waiting = s if _size(s) < (titled if s.title else untitled) else None
        if waiting is None:
            out.append(s)
    if waiting:
        out[-1:] = [DocumentSection(out[-1].paragraphs + waiting.paragraphs, out[-1].title)] if out else [waiting]
    return out


def _with_real_titles(sections: list[DocumentSection], max_chars: int) -> list[DocumentSection]:
    """A novel without chapters can still have a list of contents: two lines from the story that were set in capitals.
    If more than a whole chapter comes before the first title, and the titled ones are longer than that on average,
    they name nothing."""
    first = next((i for i, s in enumerate(sections) if s.title), None)
    if first is None or sum(map(_size, sections[:first])) <= max_chars \
            or sum(map(_size, sections[first:])) <= max_chars * sum(1 for s in sections if s.title):
        return sections
    return [DocumentSection(tuple(p for s in sections for p in s.paragraphs))]


def chapters_of(doc: Document, max_chars: int) -> list[DocumentSection]:
    """The sections with something to read. The longest ones are cut into parts of about ``max_chars`` at most: one
    chapter is one audio file."""
    kept = [DocumentSection(tuple(line for p in s.paragraphs if (line := " ".join(p.split()))), s.title) for s in doc.sections]
    kept = [s for s in kept if not all(map(_is_break, s.paragraphs))]
    if not kept:
        raise DocumentError("No text to read was found in this file.")
    return [part for s in _without_stubs(_with_real_titles(kept, max_chars)) for part in parts(s, max_chars)]


def title_of(doc: Document, filename: str) -> str:
    if doc.title and doc.title.strip():
        return doc.title.strip()[:300]
    stem = PurePosixPath(filename.replace("\\", "/")).stem.replace("_", " ")
    return " ".join(stem.split())[:300] or "Untitled book"
