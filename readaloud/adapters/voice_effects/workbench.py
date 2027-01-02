"""A voice saved in CALVIN's voice workbench (config/voice/presets/<name>.json there) as a voice preset.

The workbench leaves a setting out of files saved before it existed; its default is filled in here, so the preset
says everything and a later change of a default doesn't change a voice."""

from __future__ import annotations

from dataclasses import asdict, dataclass, fields
from typing import Callable

from ...base.models import Pauses, PostOp, VoicePreset, VoiceWeight
from .settings import EFFECTS

VERSION = 1
ON_BY_DEFAULT = {"pitch", "metallic", "tone"}        # the workbench's, for files that don't say
SOURCE = {"voice_a", "voice_b", "blend", "prosody_from", "speed", "pronounce"}
NO_PAUSE_MS = 1.0              # for a pause somebody set to 0: in a preset, 0 is the app's own pause
CADENCE = {"enabled", "gap_ms", "separate", "comma_ms", "sentence_ms", "paragraph_ms", "scene_ms"}
SAID_ALREADY = {"CALVIN": "Calvin"}                 # in every workbench voice, and of no use in a book


@dataclass(frozen=True)
class WorkbenchVoice:
    preset: VoicePreset
    left_out: tuple[str, ...]      # what this app doesn't take over, for the person to read


def read_workbench(d: dict, voice_id: str, engine: str, pronunciation: Callable[[str], str]) -> WorkbenchVoice:
    """``pronunciation``: how a voice of the engine reads English. A mix follows its first voice, as in the workbench."""
    if int(d.get("version", VERSION)) != VERSION or not isinstance(d.get("source"), dict):
        raise ValueError("this is no voice file of the workbench's format 1")
    s, left_out = d["source"], []
    main = s.get("voice_a", "am_michael")
    blend = min(max(float(s.get("blend", 0.0)), 0.0), 1.0) if s.get("voice_b") else 0.0
    mix = [VoiceWeight(v, round(w, 4)) for v, w in ((main, 1 - blend), (s.get("voice_b"), blend)) if w > 0]
    said = {k: v for k, v in (s.get("pronounce") or {}).items() if SAID_ALREADY.get(k) != v}
    if said:
        left_out.append(f"pronunciations ({', '.join(said)}): add them as word fixes in the app")
    left_out += [f"source.{k}" for k in sorted(s.keys() - SOURCE)]
    preset = VoicePreset(name=voice_id, engine=engine, voices=tuple(mix), speed=min(max(float(s.get("speed", 1.0)), 0.5), 1.5),
                         post=_effects(d, left_out), pronunciation=pronunciation(main), delivery=s.get("prosody_from") or "",
                         pauses=_pauses(d.get("cadence") or {}, left_out))
    left_out += [f"{k} (new in the workbench)" for k in sorted(d.keys() - EFFECTS.keys() - {
        "version", "name", "notes", "created", "source", "cadence", "output"})]
    return WorkbenchVoice(preset, tuple(left_out))


def _effects(d: dict, left_out: list[str]) -> tuple[PostOp, ...]:
    post = []
    for op, kind in EFFECTS.items():
        given = dict(d.get(op) or {})
        if not given.pop("enabled", op in ON_BY_DEFAULT):
            continue
        known = {f.name: type(f.default) for f in fields(kind)}
        left_out += [f"{op}.{k} (new in the workbench)" for k in sorted(given.keys() - known)]
        settings = kind(**{k: known[k](v) for k, v in given.items() if k in known})
        if op == "pitch" and not _changes_pitch(settings):
            left_out.append("the pitch effect, because all its sliders are at zero (it would only cost time)")
            continue
        post.append(PostOp(op, asdict(settings)))
    return tuple(post)


def _changes_pitch(s) -> bool:
    return bool(s.flatten or s.target_semitones or s.limit_swings or s.quantize or s.formant_shift)


def _pauses(c: dict, left_out: list[str]) -> Pauses | None:
    left_out += [f"cadence.{k} (new in the workbench)" for k in sorted(c.keys() - CADENCE)]
    if not c.get("enabled", False):
        return None
    if not c.get("separate", False):           # one even gap; paragraphs keep the app's longer pause
        gap = float(c.get("gap_ms", 200.0))
        return Pauses(phrase_ms=gap, sentence_ms=gap)
    between = {k: float(c.get(k, usual)) or NO_PAUSE_MS for k, usual in (("sentence_ms", 350.0), ("paragraph_ms", 700.0), ("scene_ms", 1500.0))}
    return Pauses(phrase_ms=float(c.get("comma_ms", 0.0)), **between)
