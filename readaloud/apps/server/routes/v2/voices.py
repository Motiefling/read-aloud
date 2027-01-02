"""/api/v2 voices people made. The list, choosing one and the samples are at /api/settings/voices."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, HTTPException, Request, Response
from pydantic import BaseModel, Field

from ...voice_import import VoiceRefused, import_voice, take_away
from .works import deps, user

router = APIRouter()


class VoiceIn(BaseModel):
    name: str = Field(max_length=60)
    file: dict[str, Any] = Field(description="what is in the file that the voice workbench saved")
    replace: bool = Field(False, description="if there is a voice of this name, make this its new version")


class VoiceImported(BaseModel):
    id: str
    name: str
    left_out: list[str] = Field(description="what the file says that this app doesn't take over, for the person to read")


@router.post("/voices", response_model=VoiceImported, summary="Import a voice from the voice workbench",
             description="For everybody. It can be chosen once the worker has recorded its sample (`state` in "
                         "/api/settings/voices). 409: there is a voice of this name, and `replace` is false.")
def add_voice(body: VoiceIn, http: Request):
    user(http)
    d = deps(http)
    try:
        with d.store.session() as s:
            done = import_voice(s, d, body.name, body.file, body.replace, d.now())
            preset = s.works.preset(s.voices.voice(done.id).preset_hash)
    except VoiceRefused as e:
        raise HTTPException(e.status, str(e)) from e
    d.samples.add(preset)
    return VoiceImported(id=done.id, name=done.name, left_out=list(done.left_out))


@router.delete("/voices/{voice_id}", status_code=204, summary="No longer offer a voice somebody made",
               description="Books narrated in it keep it. 409: it is somebody's voice, who has to choose another one first.")
def remove_voice(voice_id: str, http: Request):
    user(http)
    d = deps(http)
    try:
        with d.store.session() as s:
            take_away(s, voice_id, d.now())
    except VoiceRefused as e:
        raise HTTPException(e.status, str(e)) from e
    return Response(status_code=204)
