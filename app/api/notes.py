import uuid

from fastapi import APIRouter, Depends, HTTPException

from app.database import get_db
from app.identity import get_user_id
from app.models import NoteResponse, NoteWrite

router = APIRouter()

NOTE_COLUMNS = (
    "id, novel_id, chapter_number, user_id, title, body, shared, created_at, updated_at"
)
VISIBLE_TO_USER = "(user_id = ? OR shared = 1)"


def _present(row, user_id: str) -> dict:
    mine = row["user_id"] == user_id
    return {
        "id": row["id"],
        "novel_id": row["novel_id"],
        "chapter_number": row["chapter_number"],
        "title": row["title"],
        "body": row["body"],
        "shared": bool(row["shared"]),
        "mine": mine,
        "author": None if mine else row["user_id"],
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
    }


def _check_content(note: NoteWrite) -> NoteWrite:
    title = note.title.strip()
    body = note.body.strip()
    if not title and not body:
        raise HTTPException(400, "A note needs a title or some text")
    return note.model_copy(update={"title": title, "body": body})


def _escape_like(text: str) -> str:
    return text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


@router.get("/notes/search")
async def search_notes(q: str, user_id: str = Depends(get_user_id)):
    """Ids of novels with a visible note whose title or text contains the query."""
    query = q.strip()
    if not query:
        return {"novel_ids": []}
    pattern = f"%{_escape_like(query)}%"
    db = await get_db()
    try:
        cursor = await db.execute(
            f"SELECT DISTINCT novel_id FROM notes WHERE {VISIBLE_TO_USER} "
            "AND (title LIKE ? ESCAPE '\\' OR body LIKE ? ESCAPE '\\')",
            (user_id, pattern, pattern),
        )
        return {"novel_ids": [row["novel_id"] for row in await cursor.fetchall()]}
    finally:
        await db.close()


@router.get("/novels/{novel_id}/notes", response_model=list[NoteResponse])
async def list_notes(novel_id: str, user_id: str = Depends(get_user_id)):
    """Book notes first, then chapter notes in chapter order, each oldest first."""
    db = await get_db()
    try:
        cursor = await db.execute(
            f"SELECT {NOTE_COLUMNS} FROM notes WHERE novel_id = ? AND {VISIBLE_TO_USER} "
            "ORDER BY chapter_number IS NOT NULL, chapter_number, created_at, rowid",
            (novel_id, user_id),
        )
        return [_present(row, user_id) for row in await cursor.fetchall()]
    finally:
        await db.close()


@router.post("/novels/{novel_id}/notes", response_model=NoteResponse)
async def create_note(novel_id: str, note: NoteWrite, user_id: str = Depends(get_user_id)):
    note = _check_content(note)
    note_id = str(uuid.uuid4())
    db = await get_db()
    try:
        cursor = await db.execute("SELECT id FROM novels WHERE id = ?", (novel_id,))
        if await cursor.fetchone() is None:
            raise HTTPException(404, "Novel not found")
        await db.execute(
            "INSERT INTO notes (id, novel_id, chapter_number, user_id, title, body, shared) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            (note_id, novel_id, note.chapter_number, user_id, note.title, note.body, int(note.shared)),
        )
        await db.commit()
        cursor = await db.execute(f"SELECT {NOTE_COLUMNS} FROM notes WHERE id = ?", (note_id,))
        return _present(await cursor.fetchone(), user_id)
    finally:
        await db.close()


async def _owned_note(db, note_id: str, user_id: str):
    cursor = await db.execute(f"SELECT {NOTE_COLUMNS} FROM notes WHERE id = ?", (note_id,))
    row = await cursor.fetchone()
    if row is None or (row["user_id"] != user_id and not row["shared"]):
        raise HTTPException(404, "Note not found")
    if row["user_id"] != user_id:
        raise HTTPException(403, "Only the author can change a shared note")
    return row


@router.put("/notes/{note_id}", response_model=NoteResponse)
async def update_note(note_id: str, note: NoteWrite, user_id: str = Depends(get_user_id)):
    note = _check_content(note)
    db = await get_db()
    try:
        await _owned_note(db, note_id, user_id)
        await db.execute(
            "UPDATE notes SET chapter_number = ?, title = ?, body = ?, shared = ?, "
            "updated_at = CURRENT_TIMESTAMP WHERE id = ?",
            (note.chapter_number, note.title, note.body, int(note.shared), note_id),
        )
        await db.commit()
        cursor = await db.execute(f"SELECT {NOTE_COLUMNS} FROM notes WHERE id = ?", (note_id,))
        return _present(await cursor.fetchone(), user_id)
    finally:
        await db.close()


@router.delete("/notes/{note_id}")
async def delete_note(note_id: str, user_id: str = Depends(get_user_id)):
    db = await get_db()
    try:
        await _owned_note(db, note_id, user_id)
        await db.execute("DELETE FROM notes WHERE id = ?", (note_id,))
        await db.commit()
    finally:
        await db.close()
    return {"status": "deleted"}
