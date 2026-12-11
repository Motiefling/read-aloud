"""Voice presets: a versioned data format (voice mix + post-processing chain), meant to
be shared with CALVIN later. A preset's hash is the render key: change the voice and new
renders are made while old ones stay playable."""

from __future__ import annotations

from dataclasses import dataclass, field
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
class VoicePreset:
    name: str
    engine: str
    voices: tuple[VoiceWeight, ...]
    speed: float = 1.0
    post: tuple[PostOp, ...] = ()
    preset_version: int = PRESET_VERSION
    legacy: bool = False   # true for the preset given to renders migrated from the old app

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
        return d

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
        )

    @property
    def hash(self) -> str:
        return content_hash(self.to_dict())

    @classmethod
    def single(cls, voice: str, engine: str, speed: float = 1.0, *, legacy: bool = False,
               name: str | None = None) -> "VoicePreset":
        return cls(name=name or (f"legacy-{voice}" if legacy else voice), engine=engine,
                   voices=(VoiceWeight(voice),), speed=speed, legacy=legacy)
