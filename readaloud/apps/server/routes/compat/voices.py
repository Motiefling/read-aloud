"""/api/settings/voices: the voice list, choosing the one voice that narrates for everybody, and the preview
clips made on the worker's machine by ``readaloud.apps.cli.voice_previews`` (DESIGN_LOG D20).

The choice is kept in the database. The old route rewrote ``config.yaml`` instead, which the server's service
doesn't use (DESIGN_LOG D34)."""

from __future__ import annotations

import logging

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import FileResponse
from pydantic import BaseModel

from .....core.voice_previews import preview_key
from ...narration import choose_voice, narration_preset
from .common import deps

router = APIRouter()
log = logging.getLogger(__name__)


class VoiceSelection(BaseModel):
    voice: str


def voice_list() -> list[dict]:
    from app.api.settings import VOICES      # moves here when app/ goes
    return VOICES


def check_known(voice_id: str) -> None:
    if not any(v["id"] == voice_id for v in voice_list()):
        raise HTTPException(404, f"Unknown voice: {voice_id}")


@router.get("/voices")
def list_voices(http: Request):
    d = deps(http)
    with d.store.reading() as s:
        current = narration_preset(s, d).voices[0].id
    return {"current_voice": current, "voices": voice_list()}


@router.put("/voices/select")
def select_voice(selection: VoiceSelection, http: Request):
    check_known(selection.voice)
    d = deps(http)
    with d.store.session() as s:
        changed = choose_voice(s, d, selection.voice, d.now())
    log.info("narration voice is now %s; %d waiting chapters changed to it", selection.voice, changed)
    return {"status": "ok", "voice": selection.voice}


@router.get("/voices/{voice_id}/preview")
def preview_voice(voice_id: str, http: Request):
    check_known(voice_id)
    d = deps(http)
    path = d.files.local_path(preview_key(d.render_preset().engine, voice_id))
    if path is None or not path.is_file():
        raise HTTPException(404, f"No preview clip for {voice_id} yet. On the worker's machine, run: "
                                 "python -m readaloud.apps.cli.voice_previews")
    # no-cache: the clips keep their address when they are made again
    return FileResponse(str(path), media_type="audio/mpeg", headers={"Cache-Control": "no-cache"})
