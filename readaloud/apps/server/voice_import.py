"""Adding a voice from the file the voice workbench saves, and removing one, in the app (DESIGN_LOG D59)."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass

from ...adapters.tts.kokoro_voices import pronunciation_of
from ...adapters.voice_effects.workbench import read_workbench
from ...base.ids import content_hash
from ...core.voices import recipe_problem
from .deps import ServerDeps
from .voices import remove_voice

LARGEST = 100_000            # characters; the workbench's files have about two thousand
NOT_A_VOICE = "this isn't a voice from the workbench"


class VoiceRefused(Exception):
    def __init__(self, status: int, why: str) -> None:
        super().__init__(why)
        self.status = status


@dataclass(frozen=True)
class Imported:
    id: str
    name: str
    left_out: tuple[str, ...]


def import_voice(s, d: ServerDeps, name: str, file: dict, replace: bool, now: str) -> Imported:
    """The voice is there at once, and can be chosen when the worker has recorded its sample. A replaced voice is a new
    version: books narrated in it before keep the earlier one."""
    name = " ".join(name.split())
    if not name:
        raise VoiceRefused(422, "the voice needs a name")
    if any(v.name.casefold() == name.casefold() for v in d.listed_voices.values()):
        raise VoiceRefused(422, f"{name} is one of the voices that come with the app, so choose another name")
    there = next((v for v in s.voices.voices() if v.name.casefold() == name.casefold()), None)
    if there and not replace:
        raise VoiceRefused(409, f"there is already a voice called {there.name}")
    id = there.id if there else _new_id(s, d, name)
    try:
        if len(json.dumps(file)) > LARGEST:
            raise ValueError("too long")
        voice = read_workbench(file, id, d.render_preset().engine, pronunciation_of)
        problem = recipe_problem(voice.preset, d.listed_voices)
    except (ValueError, TypeError, AttributeError, OverflowError) as e:
        raise VoiceRefused(422, NOT_A_VOICE) from e
    if problem:
        raise VoiceRefused(422, problem)
    s.voices.save(id, name, s.works.ensure_preset(voice.preset, now), now)
    return Imported(id, name, voice.left_out)


def _new_id(s, d: ServerDeps, name: str) -> str:
    """From the name, so that a removed voice which is imported again is the same one as before."""
    stem = "own-" + (re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-")[:40] or content_hash(name)[-12:])
    id, n = stem, 1
    while (taken := s.voices.voice(id)) is not None and taken.name.casefold() != name.casefold() or id in d.listed_voices:
        n += 1
        id = f"{stem}-{n}"
    return id


def take_away(s, voice_id: str, now: str) -> None:
    there = s.voices.voice(voice_id)
    if there is None or there.removed_at is not None:
        raise VoiceRefused(404, "there is no such voice")
    if why := remove_voice(s, voice_id, now):
        raise VoiceRefused(409, why)
