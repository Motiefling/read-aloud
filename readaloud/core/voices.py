"""The voices people can choose: the engine's own, and those somebody added (DESIGN_LOG D57)."""

from __future__ import annotations

import re
from typing import Callable

from ..base.models import ListedVoice, VoicePreset, VoiceWeight

_ID = re.compile(r"[a-z0-9][a-z0-9_-]{0,63}")
LEGACY = "legacy-"                # how the presets of the migrated audio are named


def listed_preset(voice: ListedVoice, engine: str, speed: float, *, legacy: bool = False) -> VoicePreset:
    """One of the engine's voices. Those that read like everybody else keep the preset they always had, so
    their finished audio stays theirs; the others were narrated in the wrong accent until D57 and get a new one."""
    if voice.pronunciation or voice.delivery:
        return VoicePreset(name=voice.id, engine=engine, voices=(VoiceWeight(voice.id),), speed=speed,
                           pronunciation=voice.pronunciation, delivery=voice.delivery)
    return VoicePreset.single(voice.id, engine, speed, legacy=legacy)


def id_problem(voice_id: str, listed: dict[str, ListedVoice]) -> str | None:
    if not _ID.fullmatch(voice_id):
        return "a voice's id is 1 to 64 lowercase letters, digits, _ and -"
    if voice_id in listed or voice_id.startswith(LEGACY):
        return f"{voice_id} is taken by one of the engine's voices"
    return None


def _joined(names: list[str]) -> str:
    return " and ".join([", ".join(names[:-1]), names[-1]] if len(names) > 1 else names)


def about(preset: VoicePreset, name_of: Callable[[str], str]) -> str:
    """What an added voice is made of, in a line."""
    names = [name_of(v.id) for v in preset.voices]
    parts = [f"Mix of {_joined(names)}" if len(names) > 1 else f"Made from {names[0]}"]
    if preset.delivery:
        parts.append(f"with {name_of(preset.delivery)}’s rhythm")
    if preset.post:
        parts.append("with effects")
    return ", ".join(parts)
