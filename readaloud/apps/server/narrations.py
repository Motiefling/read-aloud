"""A book's narrations: which there are, asking for one in another voice, and choosing which one to hear
(DESIGN_LOG D36). Everybody who can see the book can use every one of them."""

from __future__ import annotations

import json
from dataclasses import replace

from ...base.models import Render, Work
from ...core.same_place import same_place
from .ahead import hears_another
from .deps import ServerDeps
from .narration import main_narration, queue_preset, voice_preset
from .voices import label


def heard_by(s, d: ServerDeps, uid: str, work: Work, now: str) -> str:
    return s.library.narration(uid, work.id) or main_narration(s, d, work, now)


def overview(s, d: ServerDeps, uid: str, work: Work, now: str) -> dict:
    """In a session that may write: a voice nobody used before gets its preset."""
    done, waiting = s.works.narrations(work.id), s.queue.narrations_waiting(work.id)
    hears = heard_by(s, d, uid, work, now)
    mine = s.works.ensure_preset(voice_preset(s, d, uid), now)
    others = s.library.narrations_heard(work.id)
    chapters, seconds = map(sum, zip(*done.values())) if done else (0, 0)

    def one(key: str) -> dict:
        preset = s.works.preset(key)
        missing = len(s.works.ready_for_narration(work.id, key))
        return {"id": key, **label(s, d, preset), "ready": done.get(key, (0, 0))[0], "waiting": waiting.get(key, 0),
                "missing": missing, "missing_s": round(missing * seconds / chapters) if chapters else None,
                "heard": key == hears, "in_use": key in others or key == hears}
    keys = dict.fromkeys([hears, *done, *waiting])
    return {"narrations": sorted(map(one, keys), key=lambda n: (n["voice"], n["earlier"], n["id"])), "yours": one(mine)}


def ask_for(s, d: ServerDeps, uid: str, work: Work, key: str | None, now: str) -> int:
    """Queue what a narration is missing (None: one in the caller's voice). Nobody's own choice changes: those who
    never made one keep what they hear now. Returns how many chapters were queued."""
    key = key or s.works.ensure_preset(voice_preset(s, d, uid), now)
    s.library.change_narration(work.id, None, main_narration(s, d, work, now))
    preset = s.works.preset(key)
    chapters = s.works.ready_for_narration(work.id, key)
    for section_id, input_hash, ordinal in chapters:
        queue_preset(s, work, section_id, ordinal, preset, input_hash, now)
    if chapters and s.queue.entry(work.id) is None:
        s.queue.add(work.id, now, requested_by=uid)
    if s.library.narration(uid, work.id) == key:
        hears_another(s, d, uid, work, now, whole=True)
    return len(chapters)


def choose(d: ServerDeps, uid: str, work: Work, key: str) -> None:
    """Hear another narration from now on, from the same place. The files are read outside a session (D26)."""
    now = d.now()
    with d.store.reading() as s:
        view = s.library.progress(uid, work.id)
        old = s.library.narration(uid, work.id)
        before, after = ((s.works.latest_render(view.progress.section_id, k) for k in (old, key)) if view else (None, None))
    place = None
    if before and after and before.preset_hash != after.preset_hash:
        place = same_place(view.progress.position_s, _times(d, before), _times(d, after), (before.duration_s, after.duration_s))
    with d.store.session() as s:
        s.library.change_narration(work.id, None, main_narration(s, d, work, now))
        s.library.add_entry(uid, work.id, now)
        s.library.choose_narration(uid, work.id, key)
        hears_another(s, d, uid, work, now)
        if place is not None and s.library.progress(uid, work.id) == view:       # else they went on listening meanwhile
            s.library.save_progress(uid, work.id, replace(view.progress, position_s=place, updated_at=now), now)


def _times(d: ServerDeps, render: Render) -> dict | None:
    if render.alignment.value != "full" or not render.audio_key:
        return None
    raw = d.files.read_text(render.audio_key.rsplit(".", 1)[0] + ".align.json")
    return json.loads(raw) if raw else None
