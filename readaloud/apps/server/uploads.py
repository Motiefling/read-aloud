"""Adding a book from a file: read it, store its chapters, queue them.

Everything slow (reading the file, writing to the share) happens while no database session is open. The file
itself is kept too, so a better reader can go over it again later.
"""

from __future__ import annotations

from dataclasses import dataclass

from ...adapters.persistence.sqlite.compat_store import CompatWorkState
from ...base.ids import content_hash, new_id
from ...base.models import Section, SectionDoc, StageRecord, TextLayer, Work, WorkSource
from ...base.vocab import AcquireState, Stage, StageState, Visibility
from ...core.catalog import can_see, default_visibility
from ...core.covers import MAX_BYTES, picture_type
from ...core.part import Part, part_of
from ...core.ports.document import Document, DocumentError, DocumentReader, DocumentSection
from ...core.queue.rules import boost_for
from ...core.stages import normalize
from ...core.stages.validate import gate_source
from ...core.uploads import SOURCE, chapters_of, identities, language_of, title_of
from .deps import ServerDeps
from .narration import queue_render, speech_rules, start_narration


@dataclass(frozen=True)
class _Chapter:
    section: Section
    records: list[StageRecord]
    text_hash: str
    speech_hash: str | None = None      # None: waits for its translation


@dataclass(frozen=True)
class Added:
    work_id: str
    known: bool            # the book was there already: it only went on the shelf


@dataclass(frozen=True)
class Contents:
    """What is in a file, for choosing a part of it."""
    title: str
    pages: int | None                   # None: it has no pages of its own
    chapters: list[DocumentSection]     # as they would be on the shelf


def _reader_for(d: ServerDeps, data: bytes) -> DocumentReader:
    reader = next((r for r in d.document_readers if r.recognizes(data)), None)
    if reader is None:
        kinds = ", ".join(sorted({e[1:].upper() for r in d.document_readers for e in r.extensions}))
        raise DocumentError(f"This kind of file can’t be read. These can: {kinds}.")
    return reader


def look_into(d: ServerDeps, data: bytes, filename: str) -> Contents:
    """Raises ``DocumentError``. Nothing is stored."""
    doc = _reader_for(d, data).read(data)
    language_of(doc, d.uploads.languages)            # better refused now than after choosing
    return Contents(title_of(doc, filename), doc.page_count, chapters_of(doc, d.uploads.max_chapter_chars))


def _read_part(d: ServerDeps, reader: DocumentReader, data: bytes, pages: str, chapters: str
               ) -> tuple[Document, list[tuple[int, DocumentSection]], Part | None]:
    """(the document, its chapters with their numbers, which part it is: None for all of it)"""
    if pages.strip() and chapters.strip():
        raise DocumentError("Choose pages or chapters, not both.")
    if pages.strip() and not reader.paged:
        raise DocumentError("This kind of file has no pages of its own. Choose chapters instead.")
    part = part_of("page", pages, reader.count_pages(data)) if pages.strip() else None
    doc = reader.read_pages(data, frozenset(part.numbers)) if part else reader.read(data)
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
    lang = language_of(doc, d.uploads.languages)
    title = title_of(doc, filename) + (f", {part.name}" if part else "")

    now, work_id = d.now(), new_id()
    visibility = Visibility.CATALOG if share else default_visibility(reader.kind)
    keys = [d.files.upload_key(work_id, reader.extensions[0])]
    try:
        d.files.write_bytes(keys[0], data)
        cover_key = _store_cover(d, work_id, doc)
        keys += [cover_key] if cover_key else []
        work = Work(id=work_id, title=title, author=doc.author, source_lang=lang, kind=reader.kind,
                    cover_key=cover_key, acquire_state=AcquireState.DONE, created_at=now, updated_at=now,
                    visibility=visibility, added_by=uid)
        with d.store.reading() as s:
            rules = speech_rules(s, work_id)
        stored = [_store_chapter(d, work, reader, ordinal, number, c, rules, now) for ordinal, (number, c) in enumerate(numbered, 1)]
        with d.store.session() as s:
            taken = [s.works.find_by_source(SOURCE, n) for n in names]
            if not any(w is not None and can_see(w, uid) for w in taken):       # else the same file came twice at once
                _record(s, d, work, uid, names[0] if taken[0] is None else names[1], stored, now)
                return Added(work_id, False)
    except BaseException:
        _forget_files(d, work_id, keys)
        raise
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
    return Added(work.id, True)


def _store_cover(d: ServerDeps, work_id: str, doc: Document) -> str | None:
    kind = picture_type(doc.cover) if doc.cover and len(doc.cover) <= MAX_BYTES else None
    if kind is None:
        return None
    key = d.files.cover_key(work_id, kind)
    d.files.write_bytes(key, doc.cover)
    return key


def _store_chapter(d: ServerDeps, work: Work, reader: DocumentReader, ordinal: int, number: int,
                   chapter: DocumentSection, rules: list[tuple[str, str]], now: str) -> _Chapter:
    section = Section(id=new_id(), work_id=work.id, ordinal=ordinal, number=number, title=chapter.title, created_at=now)
    blocks = normalize.blocks_from_text("\n".join(chapter.paragraphs), ordinal)
    doc = SectionDoc(work_id=work.id, section_id=section.id, source=TextLayer(lang=work.source_lang, blocks=blocks),
                     meta={"from": "upload"})
    text_hash = content_hash([[b.id, b.text] for b in blocks])
    records = [StageRecord(section_id=section.id, stage=stage, state=StageState.DONE, input_hash=text_hash,
                           config_hash=content_hash(config), output_hash=text_hash, updated_at=now,
                           output_key=d.files.doc_key(work.id, section.id), detail={"blocks": len(blocks)})
               for stage, config in ((Stage.ACQUIRE, f"upload/{reader.id}/{reader.version}"), (Stage.NORMALIZE, normalize.VERSION))]
    if work.needs_translation:
        d.files.write_doc(doc)
        return _Chapter(section, records, text_hash)
    outcome, more = gate_source(d.files, doc, rules, now, cfg=d.validation)
    if not outcome.passed:
        raise DocumentError("A word fix for all books puts Chinese or pinyin into this one, which can’t be narrated.")
    return _Chapter(section, records + more, text_hash, outcome.speech_hash)


def _record(s, d: ServerDeps, work: Work, uid: str, name: str, chapters: list[_Chapter], now: str) -> None:
    s.library.ensure_user(uid, now)
    s.works.save_work(work)
    s.works.add_source(WorkSource(work.id, SOURCE, name, None))
    s.library.add_entry(uid, work.id, now)
    start_narration(s, d, uid, work.id, now)
    s.queue.add(work.id, now, requested_by=uid)
    for c in chapters:
        s.works.add_section(c.section)
        for r in c.records:
            s.works.record_stage(r)
        if c.speech_hash is None:
            s.queue.enqueue(c.section.id, Stage.TRANSLATE, now, input_hash=c.text_hash, config_hash=content_hash(normalize.VERSION),
                            priority_hint=boost_for(work.kind, c.section.ordinal))
        else:
            queue_render(s, d, work, c.section, c.speech_hash, now)
    s.compat.save_state(CompatWorkState(work.id, len(chapters)))


def _forget_files(d: ServerDeps, work_id: str, keys: list[str]) -> None:
    """Only what this call wrote, for a book that was never recorded."""
    for key in keys:
        d.files.delete(key)
    d.files.delete_prefix(f"sections/{work_id}")
