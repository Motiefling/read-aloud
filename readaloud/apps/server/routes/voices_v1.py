"""/internal/v1/voices: voices made on the worker's machine (``readaloud.apps.cli.voices``).

    GET    /internal/v1/voices         -> VoiceList
    POST   /internal/v1/voices         AddVoice -> Ack
    DELETE /internal/v1/voices/{id}    -> Ack
"""

from __future__ import annotations

from fastapi import APIRouter, Request

from ....contracts.v1 import Ack, AddVoice, VoiceList, VoiceOut
from ..voices import add_voice, remove_voice, voice_list
from .compat.common import deps

router = APIRouter()


@router.get("", response_model=VoiceList)
def added_voices(http: Request):
    d = deps(http)
    with d.store.reading() as s:
        return VoiceList(voices=[VoiceOut(id=v["id"], name=v["name"], about=v["about"]) for v in voice_list(s, d) if "about" in v])


@router.post("", response_model=Ack)
def add(body: AddVoice, http: Request):
    d = deps(http)
    with d.store.session() as s:
        why_not = add_voice(s, d, body.id, body.name, body.preset.to_model(), d.now())
    return Ack(accepted=why_not is None, reason=why_not)


@router.delete("/{voice_id}", response_model=Ack)
def remove(voice_id: str, http: Request):
    d = deps(http)
    with d.store.session() as s:
        why_not = remove_voice(s, voice_id, d.now())
    return Ack(accepted=why_not is None, reason=why_not)
