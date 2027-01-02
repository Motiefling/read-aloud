"""Which voices there are, what somebody's voice is, and adding one (DESIGN_LOG D34, D36, D57)."""

from __future__ import annotations

import json
import logging
from dataclasses import replace

from ...base.models import VoicePreset
from ...core.voice_previews import added_preview_key, preview_key
from ...core.voices import LEGACY, about, id_problem, listed_preset
from .deps import ServerDeps

log = logging.getLogger(__name__)

VOICE = "voice"      # a user's setting; the shared one of before there was one per person counts until they choose


def voice_of(s, d: ServerDeps, uid: str | None) -> str:
    own = s.library.settings(uid).get(VOICE) if uid else None
    return json.loads(own) if own else s.compat.setting(VOICE) or d.render_preset().voices[0].id


def preset_of(s, d: ServerDeps, voice_id: str) -> VoicePreset:
    """The recipe a voice has now. One of the engine's speaks as fast as config says; an added one brings its own speed."""
    default = d.render_preset()
    if voice_id in d.listed_voices:
        return listed_preset(d.listed_voices[voice_id], default.engine, default.speed, legacy=default.legacy)
    added = s.voices.voice(voice_id)
    if added is not None and (preset := s.works.preset(added.preset_hash)) is not None:
        return preset
    return VoicePreset.single(voice_id, default.engine, default.speed, legacy=default.legacy)     # a voice of before


def label(s, d: ServerDeps, preset: VoicePreset) -> dict:
    """What a narration's voice is called. ``earlier``: the voice has changed since this narration was begun."""
    added = s.voices.voice(preset.name)
    id = added.id if added else preset.voices[0].id
    listed = d.listed_voices.get(id)
    return {"voice": id, "name": added.name if added else listed.full_name if listed else id,
            "earlier": preset_of(s, d, id).hash != preset.hash}


def voice_list(s, d: ServerDeps) -> list[dict]:
    """The added ones first: somebody made them to use them."""
    return [{"id": v.id, "name": v.name, "full_name": v.name, "language": None, "accent": "Added", "gender": "voice", "grade": "-", "about": _about(s, d, v), **_sample(d, v)}
            for v in s.voices.voices()] + [
        {"id": v.id, "name": v.name, "full_name": v.full_name, "language": v.language, "accent": v.accent, "gender": v.gender,
         "grade": v.grade} for v in d.listed_voices.values()]


def has_sample(d: ServerDeps, added) -> bool:
    return d.files.exists(added_preview_key(d.render_preset().engine, added.preset_hash))


def _sample(d: ServerDeps, added) -> dict:
    """An added voice can be chosen when its sample is there: by then a worker has shown that it can make the voice."""
    if has_sample(d, added):
        return {"state": "ready"}
    problem = d.samples.problems.get(added.preset_hash)
    return {"state": "failed", "problem": problem} if problem else {"state": "waiting"}


def _about(s, d: ServerDeps, added) -> str:
    return about(s.works.preset(added.preset_hash), lambda id: v.full_name if (v := d.listed_voices.get(id)) else id.split("_", 1)[-1].title())


def offered(s, d: ServerDeps, voice_id: str) -> bool:
    return voice_id in d.listed_voices or ((v := s.voices.voice(voice_id)) is not None and v.removed_at is None)


def clip_key(s, d: ServerDeps, voice_id: str) -> str:
    added = None if voice_id in d.listed_voices else s.voices.voice(voice_id)
    engine = d.render_preset().engine
    return added_preview_key(engine, added.preset_hash) if added else preview_key(engine, voice_id)


def add_voice(s, d: ServerDeps, voice_id: str, name: str, preset: VoicePreset, now: str) -> str | None:
    """Returns why not, or None. Books already narrated in an earlier version of the voice keep that one."""
    if problem := id_problem(voice_id, d.listed_voices):
        return problem
    if not name.strip():
        return "the voice has no name"
    if preset.engine != d.render_preset().engine or not preset.voices or preset.legacy:
        return f"narration is done by {d.render_preset().engine}, and this voice isn't made for it"
    clip = d.files.local_path(added_preview_key(preset.engine, replace(preset, name=voice_id).hash))
    if clip is None or not clip.is_file():
        return "its sample isn't on the shared drive yet"
    s.voices.save(voice_id, name.strip(), s.works.ensure_preset(replace(preset, name=voice_id), now), now)
    return None


def remove_voice(s, voice_id: str, now: str) -> str | None:
    """No longer offered. Books narrated in it keep it, and adding it again brings it back."""
    if s.library.anybody_with(VOICE, json.dumps(voice_id)):
        return "somebody has chosen it as their voice; they have to choose another one first"
    return None if s.voices.remove(voice_id, now) else f"there is no added voice {voice_id}"


def beyond(s, d: ServerDeps, worker_id: str, features: list[str]) -> list[str]:
    """The presets this worker can't narrate. Their chapters stay in the queue for one that can."""
    lacks = {h: (p, missing) for h, p in s.works.presets().items() if (missing := p.needs - set(features))}
    for h, (p, missing) in lacks.items():
        if (worker_id, h) not in d.voices_beyond:
            d.voices_beyond.add((worker_id, h))
            log.warning("the worker %s can't narrate with the voice %s (it needs %s): chapters in that voice wait until the "
                        "worker is updated or its packages are installed", worker_id, p.name.removeprefix(LEGACY), ", ".join(sorted(missing)))
    return list(lacks)
