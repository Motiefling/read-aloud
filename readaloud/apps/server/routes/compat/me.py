"""/api/me: per-user settings, listened chapters and the localStorage migration."""

from __future__ import annotations

import json

from fastapi import APIRouter, HTTPException, Request

from .....base.models import Progress
from .common import deps, user_id
from .schemas import UserMigrationRequest, UserSettingUpdate

router = APIRouter()

SETTING_KEYS = {"novel_sort", "novel_sort_by", "chapter_sort", "novel_filter", "novel_tags", "hide_read",
                "playback_speed"}


@router.get("")
def get_me(http: Request):
    uid = user_id(http)
    with deps(http).store.session() as s:
        settings = {k: json.loads(v) for k, v in s.library.settings(uid).items()}
        listened: dict[str, list[int]] = {}
        for m in s.library.listened(uid):
            listened.setdefault(m.work_id, []).append(m.number)
        views = s.library.all_progress(uid)
    rows = [{"novel_id": v.work_id, "chapter_number": v.number, "position_seconds": v.progress.position_s,
             "playback_speed": v.progress.speed, "updated_at": v.progress.updated_at} for v in views]
    return {
        "user_id": uid,
        "settings": settings,
        "listened": listened,
        "resume": rows[0] if rows else None,
        "played": {r["novel_id"]: r["updated_at"] for r in rows},
        "progress": {r["novel_id"]: r["chapter_number"] for r in rows},
    }


@router.put("/settings/{key}")
def set_setting(key: str, update: UserSettingUpdate, http: Request):
    if key not in SETTING_KEYS:
        raise HTTPException(404, f"Unknown setting '{key}'")
    d = deps(http)
    with d.store.session() as s:
        s.library.set_setting(user_id(http), key, json.dumps(update.value), d.now())
    return {"status": "saved"}


def _section(s, novel_id: str, number: int):
    return s.works.section_by_number(novel_id, number) if s.works.get_work(novel_id) else None


@router.put("/listened/{novel_id}/{chapter_number}")
def mark_listened(novel_id: str, chapter_number: int, http: Request):
    """Missing novels and chapters are ignored (phase 0 bug 12, fixed)."""
    d = deps(http)
    with d.store.session() as s:
        sec = _section(s, novel_id, chapter_number)
        if sec is not None:
            s.library.mark_listened(user_id(http), novel_id, sec.id, d.now())
    return {"status": "saved"}


@router.delete("/listened/{novel_id}/{chapter_number}")
def unmark_listened(novel_id: str, chapter_number: int, http: Request):
    with deps(http).store.session() as s:
        sec = _section(s, novel_id, chapter_number)
        if sec is not None:
            s.library.unmark_listened(user_id(http), novel_id, sec.id)
    return {"status": "deleted"}


@router.post("/migrate")
def migrate_local_state(payload: UserMigrationRequest, http: Request):
    """Import a browser's localStorage state without overwriting anything already stored.
    Items for missing novels or chapters are skipped (phase 0 bug 12, fixed)."""
    d = deps(http)
    uid, now = user_id(http), d.now()
    with d.store.session() as s:
        for key, value in payload.settings.items():
            if key in SETTING_KEYS:
                s.library.set_setting(uid, key, json.dumps(value), now, only_if_absent=True)
        for novel_id, numbers in payload.listened.items():
            for number in numbers:
                sec = _section(s, novel_id, number)
                if sec is not None:
                    s.library.mark_listened(uid, novel_id, sec.id, now)
        for novel_id, state in payload.playback.items():
            sec = _section(s, novel_id, state.chapter_number)
            if sec is not None:
                s.library.save_progress(uid, novel_id, Progress(
                    entry_id="", section_id=sec.id, position_s=state.position_seconds, speed=state.playback_speed,
                    updated_at=now), now, only_if_absent=True)
    return {"status": "migrated"}
