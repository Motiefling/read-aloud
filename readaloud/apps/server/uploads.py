"""Adding a book from a file: read it, store its chapters, queue them.

Everything slow (reading the file, writing to the share) happens while no database session is open. The file
itself is kept too, so a better reader can go over it again later.
"""

from __future__ import annotations

from dataclasses import dataclass

from ...base.ids import content_hash, new_id
from ...base.models import Work, WorkSource
from ...base.vocab import AcquireState, Visibility
from ...core.catalog import can_see, default_visibility
from ...core.covers import MAX_BYTES, picture_type
from ...core.given_tags import kind_tags
from ...core.part import Part, part_of
from ...core.ports.document import Document, DocumentError, DocumentReader, DocumentSection, OnlyPictures
from ...core.uploads import SOURCE, chapters_of, identities, language_of, title_of
from .book_chapters import StoredChapter, record_chapters, store_chapter
from .ahead import usual_plan
from .deps import ServerDeps
from .give_tags import give_tags
from .narration import speech_rules, start_narration


@dataclass(frozen=True)
class Added:
    work_id: str
    known: bool            # the book was there already: it only went on the shelf
    scan_pages: int = 0    # to recognize first (``scan_desk``); its chapters come after that


@dataclass(frozen=True)
class Contents:
    """What is in a file, for choosing a part of it."""
    title: str
    pages: int | None                   # None: it has no pages of its own
    chapters: list[DocumentSection]     # as they would be on the shelf; none for a scan, which isn't read yet


def _reader_for(d: ServerDeps, data: bytes) -> DocumentReader:
    reader = next((r for r in d.document_readers if r.recognizes(data)), None)
    if reader is None:
        kinds = ", ".join(sorted({e[1:].upper() for r in d.document_readers for e in r.extensions}))
        raise DocumentError(f"This kind of file can’t be read. These can: {kinds}.")
    return reader


def look_into(d: ServerDeps, data: bytes, filename: str) -> Contents:
    """Raises ``DocumentError``. Nothing is stored."""
    reader = _reader_for(d, data)
    try:
        doc = reader.read(data)
    except OnlyPictures as e:
        return Contents(title_of(_if_readable(reader, e), filename), e.about.page_count, [])
    language_of(doc, d.uploads.languages)            # better refused now than after choosing
    d.looked_into = (content_hash(data), doc)        # most likely it is added next, and a long PDF takes long to read
    return Contents(title_of(doc, filename), doc.page_count, chapters_of(doc, d.uploads.max_chapter_chars))


def _if_readable(reader: DocumentReader, e: OnlyPictures) -> Document:
    if not reader.reads_pictures:
        raise DocumentError(f"{e} This server isn’t set up to read scans.") from None
    return e.about


def _whole(d: ServerDeps, reader: DocumentReader, data: bytes) -> Document:
    known, d.looked_into = d.looked_into, None       # one file at a time, and not longer than it takes to add it
    return known[1] if known and known[0] == content_hash(data) else reader.read(data)


def _read_part(d: ServerDeps, reader: DocumentReader, data: bytes, pages: str, chapters: str
               ) -> tuple[Document, list[tuple[int, DocumentSection]], Part | None]:
    """(the document, its chapters with their numbers, which part it is: None for all of it). No chapters: a scan,
    to be read later."""
    if pages.strip() and chapters.strip():
        raise DocumentError("Choose pages or chapters, not both.")
    if pages.strip() and not reader.paged:
        raise DocumentError("This kind of file has no pages of its own. Choose chapters instead.")
    part = part_of("page", pages, reader.count_pages(data)) if pages.strip() else None
    try:
        doc = reader.read_pages(data, frozenset(part.numbers)) if part else _whole(d, reader, data)
    except OnlyPictures as e:
        doc = _if_readable(reader, e)
        if chapters.strip():
            raise DocumentError("This is a scan, so its chapters aren’t known. Choose pages instead.") from None
        return doc, [], part
    try:
        found = list(enumerate(chapters_of(doc, d.uploads.max_chapter_chars), 1))
    except DocumentError:
        if part is None:
            raise
        raise DocumentError("There is no text to read on these pages.") from None
    if (chosen := part_of("chapter", chapters, len(found))) is not None:
        return doc, [c for c in found if c[0] in chosen.numbers], chosen
    return doc, found, part


def add_file(d: ServerDeps, uid: str, data: bytes, filename: str, *, share: bool, pages: str = "", chapters: str = "") -> Added:
    """``pages`` or ``chapters``: only those, like "47-90, 120" (``core.part``). Each part of a file is a book of its own.
    Raises ``DocumentError`` with words for the person who sent the file."""
    reader = _reader_for(d, data)
    whole = not pages.strip() and not chapters.strip()
    names = identities(content_hash(data), uid, reader.id, reader.version)
    if whole and (found := _add_known(d, uid, names)) is not None:
        return found
    doc, numbered, part = _read_part(d, reader, data, pages, chapters)
    if not whole:
        names = identities(content_hash(data), uid, reader.id, reader.version, part.name if part else "")
        if (found := _add_known(d, uid, names)) is not None:
            return found
    scan = not numbered
    lang = "en" if scan else language_of(doc, d.uploads.languages)
    title = title_of(doc, filename) + (f", {part.name}" if part else "")

    now, work_id = d.now(), new_id()
    visibility = Visibility.CATALOG if share else default_visibility(reader.kind)
    added = None
    keys = [d.files.upload_key(work_id, reader.extensions[0])]
    try:
        d.files.write_bytes(keys[0], data)
        if scan:
            keys.append(d.scans.note(d, work_id, part.numbers if part else None))
        cover_key = _store_cover(d, work_id, doc)
        keys += [cover_key] if cover_key else []
        work = Work(id=work_id, title=title, author=doc.author, source_lang=lang, kind=reader.kind,
                    cover_key=cover_key, acquire_state=AcquireState.PENDING if scan else AcquireState.DONE, created_at=now, updated_at=now,
                    visibility=visibility, added_by=uid)
        with d.store.reading() as s:
            rules = speech_rules(s, work_id)
        stored = [store_chapter(d, work, reader, ordinal, number, c, rules, now) for ordinal, (number, c) in enumerate(numbered, 1)]
        with d.store.session() as s:
            taken = [s.works.find_by_source(SOURCE, n) for n in names]
            if not any(w is not None and can_see(w, uid) for w in taken):       # else the same file came twice at once
                _record(s, d, work, uid, names[0] if taken[0] is None else names[1], stored, now)
                added = Added(work_id, False, (len(part.numbers) if part else doc.page_count) if scan else 0)
    except BaseException:
        _forget_files(d, work_id, keys)
        raise
    if added is not None:
        if scan:
            d.scans.add(d, work_id)
        return added
    _forget_files(d, work_id, keys)
    return _add_known(d, uid, names) or Added(work_id, True)


def _add_known(d: ServerDeps, uid: str, names: tuple[str, str]) -> Added | None:
    with d.store.reading() as s:
        work = next((w for n in names if (w := s.works.find_by_source(SOURCE, n)) is not None and can_see(w, uid)), None)
    if work is None:
        return None
    with d.store.session() as s:
        s.library.ensure_user(uid, d.now())
        s.library.add_entry(uid, work.id, d.now())
    if work.acquire_state is AcquireState.FAILED:            # a scan that couldn't be read: once more
        d.scans.again(d, work.id)
    return Added(work.id, True)


def _store_cover(d: ServerDeps, work_id: str, doc: Document) -> str | None:
    kind = picture_type(doc.cover) if doc.cover and len(doc.cover) <= MAX_BYTES else None
    if kind is None:
        return None
    key = d.files.cover_key(work_id, kind)
    d.files.write_bytes(key, doc.cover)
    return key


def _record(s, d: ServerDeps, work: Work, uid: str, name: str, chapters: list[StoredChapter], now: str) -> None:
    s.library.ensure_user(uid, now)
    s.works.save_work(work)
    s.works.add_source(WorkSource(work.id, SOURCE, name, None))
    give_tags(s, work.id, kind_tags(work.kind))
    s.library.add_entry(uid, work.id, now)
    start_narration(s, d, uid, work.id, now)
    usual_plan(s, d, uid, work, now)
    s.queue.add(work.id, now, requested_by=uid)
    record_chapters(s, d, work, chapters, now)


def _forget_files(d: ServerDeps, work_id: str, keys: list[str]) -> None:
    """Only what this call wrote, for a book that was never recorded."""
    for key in keys:
        d.files.delete(key)
    d.files.delete_prefix(f"sections/{work_id}")
