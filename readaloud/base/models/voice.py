"""Voice presets: a versioned data format (voice mix, how it speaks, effects). A preset's hash is
the render key: change the voice and new renders are made while old ones stay playable.

What a preset doesn't use is left out of ``to_dict``, so the hashes of presets from before a field
existed never change, and no finished audio counts as somebody else's (DESIGN_LOG D57)."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any

from ..ids import content_hash

PRESET_VERSION = 1


@dataclass(frozen=True, slots=True)
class VoiceWeight:
    id: str
    weight: float = 1.0


@dataclass(frozen=True, slots=True)
class PostOp:
    op: str
    params: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class Pauses:
    """Milliseconds of silence. 0 = as it is without them: no cut at commas, the app's own pause elsewhere."""
    phrase_ms: float = 0.0       # after a comma, colon or dash within a sentence
    sentence_ms: float = 0.0
    paragraph_ms: float = 0.0
    scene_ms: float = 0.0        # at a line of only symbols (***)


@dataclass(frozen=True, slots=True)
class VoicePreset:
    name: str
    engine: str
    voices: tuple[VoiceWeight, ...]
    speed: float = 1.0
    post: tuple[PostOp, ...] = ()
    preset_version: int = PRESET_VERSION
    legacy: bool = False   # true for the preset given to renders migrated from the old app
    pronunciation: str = ""      # 'en-us' or 'en-gb'; '' = the engine's default
    delivery: str = ""           # a voice whose rhythm and melody are borrowed; '' = the voices' own
    pauses: Pauses | None = None

    def to_dict(self) -> dict[str, Any]:
        d: dict[str, Any] = {
            "preset_version": self.preset_version,
            "name": self.name,
            "engine": self.engine,
            "voices": [{"id": v.id, "weight": v.weight} for v in self.voices],
            "speed": self.speed,
            "post": [{"op": p.op, "params": dict(p.params)} for p in self.post],
        }
        if self.legacy:
            d["legacy"] = True
        if self.pronunciation:
            d["pronunciation"] = self.pronunciation
        if self.delivery:
            d["delivery"] = self.delivery
        if self.pauses:
            d["pauses"] = asdict(self.pauses)
        return d

    @property
    def needs(self) -> frozenset[str]:
        """What an engine has to be able to do for this voice, beyond mixing. One that can't must not
        narrate it: it would leave that out and sound like somebody else."""
        out = {f"effect:{p.op}" for p in self.post}
        if self.pronunciation:
            out.add(f"pronunciation:{self.pronunciation}")
        if self.delivery:
            out.add("delivery")
        if self.pauses:
            out.add("pauses")
        return frozenset(out)

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "VoicePreset":
        return cls(
            name=d["name"],
            engine=d["engine"],
            voices=tuple(VoiceWeight(v["id"], float(v.get("weight", 1.0))) for v in d["voices"]),
            speed=float(d.get("speed", 1.0)),
            post=tuple(PostOp(p["op"], dict(p.get("params", {}))) for p in d.get("post", [])),
            preset_version=int(d.get("preset_version", PRESET_VERSION)),
            legacy=bool(d.get("legacy", False)),
            pronunciation=d.get("pronunciation", ""),
            delivery=d.get("delivery", ""),
            pauses=Pauses(**d["pauses"]) if d.get("pauses") else None,
        )

    @property
    def hash(self) -> str:
        return content_hash(self.to_dict())

    @classmethod
    def single(cls, voice: str, engine: str, speed: float = 1.0, *, legacy: bool = False,
               name: str | None = None) -> "VoicePreset":
        return cls(name=name or (f"legacy-{voice}" if legacy else voice), engine=engine,
                   voices=(VoiceWeight(voice),), speed=speed, legacy=legacy)


@dataclass(frozen=True, slots=True)
class ListedVoice:
    """A voice that comes with the engine."""
    id: str
    name: str
    accent: str
    gender: str
    grade: str                   # by the engine's makers
    language: str                # the one it was made for, as the voice list is grouped
    full_name: str               # tells it apart where the language isn't beside it
    pronunciation: str = ""      # these two as in VoicePreset
    delivery: str = ""


@dataclass(frozen=True, slots=True)
class AddedVoice:
    """A voice somebody made. Its preset's name is the voice's id, in every version of it."""
    id: str
    name: str
    preset_hash: str             # the version new narrations get
    created_at: str
    updated_at: str
    removed_at: str | None = None    # no longer offered; books narrated in it keep it
