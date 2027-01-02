"""/api/settings/voices: the voice list, choosing the voice for the books somebody adds, and the preview clips
made on the worker's machine by ``readaloud.apps.cli.voice_previews`` (DESIGN_LOG D20).

The choice is kept in the database, per person (DESIGN_LOG D34, D36)."""

from __future__ import annotations

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import FileResponse
from pydantic import BaseModel

from ...narration import choose_voice
from ...voices import clip_key, has_sample, offered, voice_list, voice_of
from .common import deps, user_id

router = APIRouter()


class VoiceSelection(BaseModel):
    voice: str


def check_offered(s, d, voice_id: str) -> None:
    if not offered(s, d, voice_id):
        raise HTTPException(404, f"Unknown voice: {voice_id}")


@router.get("/voices")
def list_voices(http: Request):
    d = deps(http)
    with d.store.reading() as s:
        return {"current_voice": voice_of(s, d, user_id(http)), "voices": voice_list(s, d)}


@router.put("/voices/select")
def select_voice(selection: VoiceSelection, http: Request):
    d = deps(http)
    with d.store.session() as s:
        check_offered(s, d, selection.voice)
        added = None if selection.voice in d.listed_voices else s.voices.voice(selection.voice)
        if added is not None and not has_sample(d, added):
            raise HTTPException(409, f"{added.name} has no sample yet")
        choose_voice(s, d, user_id(http), selection.voice, d.now())
    return {"status": "ok", "voice": selection.voice}


@router.get("/voices/{voice_id}/preview")
def preview_voice(voice_id: str, http: Request):
    d = deps(http)
    with d.store.reading() as s:
        check_offered(s, d, voice_id)
        path = d.files.local_path(clip_key(s, d, voice_id))
    if path is None or not path.is_file():
        raise HTTPException(404, f"No preview clip for {voice_id} yet. On the worker's machine, run: "
                                 "python -m readaloud.apps.cli.voice_previews")
    # no-cache: the clips keep their address when they are made again
    return FileResponse(str(path), media_type="audio/mpeg", headers={"Cache-Control": "no-cache"})
