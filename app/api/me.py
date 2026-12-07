import json

from fastapi import APIRouter, Depends, HTTPException

from app.database import get_db
from app.identity import get_user_id
from app.models import UserMigrationRequest, UserSettingUpdate

router = APIRouter()

SETTING_KEYS = {"novel_sort", "novel_sort_by", "chapter_sort", "novel_filter", "novel_tags", "hide_read", "playback_speed"}


def _check_key(key: str) -> None:
    if key not in SETTING_KEYS:
        raise HTTPException(404, f"Unknown setting '{key}'")


@router.get("")
async def get_me(user_id: str = Depends(get_user_id)):
    """Everything the client needs to know about the current user."""
    db = await get_db()
    try:
        cursor = await db.execute(
            "SELECT key, value FROM user_settings WHERE user_id = ?", (user_id,),
        )
        settings = {row["key"]: json.loads(row["value"]) for row in await cursor.fetchall()}

        cursor = await db.execute(
            "SELECT novel_id, chapter_number FROM listened_chapters "
            "WHERE user_id = ? ORDER BY chapter_number",
            (user_id,),
        )
        listened: dict[str, list[int]] = {}
        for row in await cursor.fetchall():
            listened.setdefault(row["novel_id"], []).append(row["chapter_number"])

        cursor = await db.execute(
            "SELECT novel_id, chapter_number, position_seconds, playback_speed, updated_at "
            "FROM playback_state WHERE user_id = ? "
            "ORDER BY updated_at DESC",
            (user_id,),
        )
        playback_rows = await cursor.fetchall()
        resume = playback_rows[0] if playback_rows else None
    finally:
        await db.close()

    return {
        "user_id": user_id,
        "settings": settings,
        "listened": listened,
        "resume": dict(resume) if resume else None,
        "played": {row["novel_id"]: row["updated_at"] for row in playback_rows},
        "progress": {row["novel_id"]: row["chapter_number"] for row in playback_rows},
    }


@router.put("/settings/{key}")
async def set_setting(key: str, update: UserSettingUpdate, user_id: str = Depends(get_user_id)):
    _check_key(key)
    db = await get_db()
    try:
        await db.execute(
            "INSERT INTO user_settings (user_id, key, value) VALUES (?, ?, ?) "
            "ON CONFLICT(user_id, key) DO UPDATE SET "
            "value = excluded.value, updated_at = CURRENT_TIMESTAMP",
            (user_id, key, json.dumps(update.value)),
        )
        await db.commit()
    finally:
        await db.close()
    return {"status": "saved"}


@router.put("/listened/{novel_id}/{chapter_number}")
async def mark_listened(novel_id: str, chapter_number: int, user_id: str = Depends(get_user_id)):
    db = await get_db()
    try:
        await db.execute(
            "INSERT OR IGNORE INTO listened_chapters (user_id, novel_id, chapter_number) "
            "SELECT ?, id, ? FROM novels WHERE id = ?",
            (user_id, chapter_number, novel_id),
        )
        await db.commit()
    finally:
        await db.close()
    return {"status": "saved"}


@router.delete("/listened/{novel_id}/{chapter_number}")
async def unmark_listened(novel_id: str, chapter_number: int, user_id: str = Depends(get_user_id)):
    db = await get_db()
    try:
        await db.execute(
            "DELETE FROM listened_chapters "
            "WHERE user_id = ? AND novel_id = ? AND chapter_number = ?",
            (user_id, novel_id, chapter_number),
        )
        await db.commit()
    finally:
        await db.close()
    return {"status": "deleted"}


@router.post("/migrate")
async def migrate_local_state(payload: UserMigrationRequest, user_id: str = Depends(get_user_id)):
    """Import state from a browser's localStorage without overwriting anything already stored."""
    db = await get_db()
    try:
        for key, value in payload.settings.items():
            if key in SETTING_KEYS:
                await db.execute(
                    "INSERT OR IGNORE INTO user_settings (user_id, key, value) VALUES (?, ?, ?)",
                    (user_id, key, json.dumps(value)),
                )

        for novel_id, chapter_numbers in payload.listened.items():
            await db.executemany(
                "INSERT OR IGNORE INTO listened_chapters (user_id, novel_id, chapter_number) "
                "SELECT ?, id, ? FROM novels WHERE id = ?",
                [(user_id, number, novel_id) for number in chapter_numbers],
            )

        for novel_id, state in payload.playback.items():
            await db.execute(
                "INSERT OR IGNORE INTO playback_state "
                "(user_id, novel_id, chapter_number, position_seconds, playback_speed) "
                "SELECT ?, id, ?, ?, ? FROM novels WHERE id = ?",
                (user_id, state.chapter_number, state.position_seconds, state.playback_speed, novel_id),
            )

        await db.commit()
    finally:
        await db.close()
    return {"status": "migrated"}
