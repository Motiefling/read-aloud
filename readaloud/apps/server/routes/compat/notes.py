"""/api/notes and /api/novels/{id}/notes: the old routes, on the repository."""

from __future__ import annotations

from dataclasses import replace

from fastapi import APIRouter, HTTPException, Request

from .....base.ids import new_id
from .....base.models import Note
from .common import deps, user_id
from .visibility import hidden_works
from .schemas import NoteResponse, NoteWrite

router = APIRouter()


def _present(note: Note, viewer: str, number: int | None) -> dict:
    mine = note.author_id == viewer
    return {"id": note.id, "novel_id": note.work_id, "chapter_number": number, "title": note.title,
            "body": note.body, "shared": note.shared, "mine": mine, "author": None if mine else note.author_id,
            "created_at": note.created_at, "updated_at": note.updated_at}


def _check_content(note: NoteWrite) -> NoteWrite:
    title, body = note.title.strip(), note.body.strip()
    if not title and not body:
        raise HTTPException(400, "A note needs a title or some text")
    return note.model_copy(update={"title": title, "body": body})


def _section_id(s, work_id: str, number: int | None) -> str | None:
    """A note on a chapter that doesn't exist is refused (phase 0 bug 12, fixed)."""
    if number is None:
        return None
    sec = s.works.section_by_number(work_id, number)
    if sec is None:
        raise HTTPException(404, "Chapter not found")
    return sec.id


def _number(s, note: Note) -> int | None:
    return s.works.section_numbers(note.work_id).get(note.section_id) if note.section_id else None


@router.get("/notes/search")
def search_notes(q: str, http: Request):
    query = q.strip()
    if not query:
        return {"novel_ids": []}
    with deps(http).store.reading() as s:
        hidden = hidden_works(s, user_id(http))
        return {"novel_ids": [w for w in s.library.search_notes(user_id(http), query) if w not in hidden]}


@router.get("/novels/{novel_id}/notes", response_model=list[NoteResponse])
def list_notes(novel_id: str, http: Request):
    viewer = user_id(http)
    with deps(http).store.reading() as s:
        numbers = s.works.section_numbers(novel_id)
        return [_present(n, viewer, numbers.get(n.section_id)) for n in s.library.notes_for_work(novel_id, viewer)]


@router.post("/novels/{novel_id}/notes", response_model=NoteResponse)
def create_note(novel_id: str, note: NoteWrite, http: Request):
    note = _check_content(note)
    d, viewer = deps(http), user_id(http)
    now = d.now()
    with d.store.session() as s:
        if s.works.get_work(novel_id) is None:
            raise HTTPException(404, "Novel not found")
        n = Note(id=new_id(), work_id=novel_id, author_id=viewer, section_id=_section_id(s, novel_id, note.chapter_number),
                 title=note.title, body=note.body, shared=note.shared, created_at=now, updated_at=now)
        s.library.save_note(n)
        return _present(n, viewer, _number(s, n))


def _owned(s, note_id: str, viewer: str) -> Note:
    n = s.library.note(note_id)
    if n is None or (n.author_id != viewer and not n.shared):
        raise HTTPException(404, "Note not found")
    if n.author_id != viewer:
        raise HTTPException(403, "Only the author can change a shared note")
    return n


@router.put("/notes/{note_id}", response_model=NoteResponse)
def update_note(note_id: str, note: NoteWrite, http: Request):
    """Replace a note. Omitted fields reset to their defaults (phase 0 bug 15, kept)."""
    note = _check_content(note)
    d, viewer = deps(http), user_id(http)
    with d.store.session() as s:
        n = _owned(s, note_id, viewer)
        n = replace(n, section_id=_section_id(s, n.work_id, note.chapter_number), title=note.title, body=note.body,
                    shared=note.shared, updated_at=d.now())
        s.library.save_note(n)
        return _present(n, viewer, _number(s, n))


@router.delete("/notes/{note_id}")
def delete_note(note_id: str, http: Request):
    with deps(http).store.session() as s:
        _owned(s, note_id, user_id(http))
        s.library.delete_note(note_id)
    return {"status": "deleted"}
