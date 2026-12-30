from __future__ import annotations

from typing import Any

from ...base.models.voice import PostOp, VoicePreset, VoiceWeight
from .common import Part


class VoiceWeightV1(Part):
    id: str
    weight: float = 1.0


class PostOpV1(Part):
    op: str
    params: dict[str, Any] = {}


class VoicePresetV1(Part):
    preset_version: int = 1
    name: str
    engine: str
    voices: list[VoiceWeightV1]
    speed: float = 1.0
    post: list[PostOpV1] = []
    legacy: bool = False

    @classmethod
    def from_model(cls, p: VoicePreset) -> "VoicePresetV1":
        return cls.model_validate(p.to_dict())

    def to_model(self) -> VoicePreset:
        return VoicePreset(
            name=self.name, engine=self.engine, speed=self.speed, legacy=self.legacy,
            preset_version=self.preset_version,
            voices=tuple(VoiceWeight(v.id, v.weight) for v in self.voices),
            post=tuple(PostOp(p.op, dict(p.params)) for p in self.post),
        )
