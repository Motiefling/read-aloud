from __future__ import annotations

from typing import Any

from ...base.models.voice import Pauses, PostOp, VoicePreset, VoiceWeight
from .common import Message, Part


class VoiceWeightV1(Part):
    id: str
    weight: float = 1.0


class PostOpV1(Part):
    op: str
    params: dict[str, Any] = {}


class PausesV1(Part):
    phrase_ms: float = 0.0
    sentence_ms: float = 0.0
    paragraph_ms: float = 0.0
    scene_ms: float = 0.0


class VoicePresetV1(Part):
    """A worker from before ``pronunciation``, ``delivery`` and ``pauses`` would drop them, so the server gives such
    a voice only to one whose ``WorkerCapabilities.voice_features`` cover it."""
    preset_version: int = 1
    name: str
    engine: str
    voices: list[VoiceWeightV1]
    speed: float = 1.0
    post: list[PostOpV1] = []
    legacy: bool = False
    pronunciation: str = ""
    delivery: str = ""
    pauses: PausesV1 | None = None

    @classmethod
    def from_model(cls, p: VoicePreset) -> "VoicePresetV1":
        return cls.model_validate(p.to_dict())

    def to_model(self) -> VoicePreset:
        return VoicePreset(
            name=self.name, engine=self.engine, speed=self.speed, legacy=self.legacy,
            preset_version=self.preset_version,
            voices=tuple(VoiceWeight(v.id, v.weight) for v in self.voices),
            post=tuple(PostOp(p.op, dict(p.params)) for p in self.post),
            pronunciation=self.pronunciation, delivery=self.delivery,
            pauses=Pauses(**self.pauses.model_dump()) if self.pauses else None,
        )


class AddVoice(Message):
    """A voice made on the worker's machine. Its preview clip is on the data dir already. An id that exists gets
    a new version."""
    id: str
    name: str
    preset: VoicePresetV1


class VoiceOut(Part):
    id: str
    name: str
    about: str


class VoiceList(Message):
    voices: list[VoiceOut] = []
