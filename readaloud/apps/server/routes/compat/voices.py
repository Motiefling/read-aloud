"""/api/settings/voices/{id}/preview: the clip made on the worker's machine by
``readaloud.apps.cli.voice_previews``. Replaces the old route, which ran Kokoro inside the
server and so failed on a server without the audio packages (DESIGN_LOG D20)."""

from __future__ import annotations

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import FileResponse

from .....core.voice_previews import preview_key
from .common import deps

router = APIRouter()


@router.get("/voices/{voice_id}/preview")
def preview_voice(voice_id: str, http: Request):
    from app.api.settings import VOICES      # the voice list moves here with the rest of voice settings
    if not any(v["id"] == voice_id for v in VOICES):
        raise HTTPException(404, f"Unknown voice: {voice_id}")
    d = deps(http)
    path = d.files.local_path(preview_key(d.render_preset().engine, voice_id))
    if path is None or not path.is_file():
        raise HTTPException(404, f"No preview clip for {voice_id} yet. On the worker's machine, run: "
                                 "python -m readaloud.apps.cli.voice_previews")
    # no-cache: the clips keep their address when they are made again
    return FileResponse(str(path), media_type="audio/mpeg", headers={"Cache-Control": "no-cache"})
