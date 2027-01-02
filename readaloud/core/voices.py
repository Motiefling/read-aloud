"""The voices people can choose: the engine's own, and those somebody added (DESIGN_LOG D57)."""

from __future__ import annotations

import math
import re
from typing import Callable, Container

from ..base.models import ListedVoice, VoicePreset, VoiceWeight

_ID = re.compile(r"[a-z0-9][a-z0-9_-]{0,63}")
LONGEST_PAUSE_MS = 10_000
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


def recipe_problem(preset: VoicePreset, known: Container[str]) -> str | None:
    """What is wrong with a recipe from outside, or None. An engine asked for a voice it doesn't know would look for it
    on the disk or the internet."""
    used = [v.id for v in preset.voices] + ([preset.delivery] if preset.delivery else [])
    if unknown := [v for v in used if v not in known]:
        return f"it uses {_joined(unknown)}, which the app doesn't have"
    p = preset.pauses
    pauses = (p.phrase_ms, p.sentence_ms, p.paragraph_ms, p.scene_ms) if p else ()
    if not all(0 <= ms <= LONGEST_PAUSE_MS for ms in pauses):
        return f"it has a pause that isn't between 0 and {LONGEST_PAUSE_MS / 1000:.0f} seconds"
    if not all(math.isfinite(x) for x in (preset.speed, *(v for op in preset.post for v in op.params.values()))):
        return "one of its settings isn't a number"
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
