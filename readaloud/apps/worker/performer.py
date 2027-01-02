"""A TTS engine that can do everything a voice preset asks for: the engine speaks, and what it can't do itself (pauses
within a sentence, effects) is added to what it said. To the rest of the worker it is an engine like any other."""

from __future__ import annotations

from dataclasses import replace

from ...adapters.audio.assemble import join_phrases
from ...base.models import VoicePreset
from ...core.ports.effects import VoiceEffects
from ...core.ports.tts import SentenceAudio, TTSEngine
from ...core.stages.phrases import phrases


class Performer:
    def __init__(self, engine: TTSEngine, effects: VoiceEffects) -> None:
        self.engine, self.effects, self.id = engine, effects, engine.id
        self.capabilities = replace(engine.capabilities, voice_features=engine.capabilities.voice_features | {"pauses"}
                                    | {f"effect:{op}" for op in effects.supported})

    def version(self) -> str:
        return self.engine.version()

    @property
    def loaded(self) -> bool:
        return getattr(self.engine, "loaded", False)

    def unload(self) -> None:
        self.engine.unload()

    def synthesize(self, text: str, preset: VoicePreset) -> SentenceAudio:
        missing = preset.needs - self.capabilities.voice_features
        if missing:              # the server doesn't send such a voice; narrating it anyway would sound like another
            raise ValueError(f"this worker can't narrate with the voice {preset.name}: it needs {', '.join(sorted(missing))}")
        out = self.engine.synthesize(text, preset) if preset.pauses is None else self._with_pauses(text, preset)
        if out.samples.size and preset.post:
            out.samples = self.effects.apply(out.samples, out.sample_rate, preset.post)
        return out

    def _with_pauses(self, text: str, preset: VoicePreset) -> SentenceAudio:
        gap_ms = preset.pauses.phrase_ms
        said = [self.engine.synthesize(p, preset) for p in (phrases(text) if gap_ms > 0 else [text])] or [self.engine.synthesize(text, preset)]
        sr = self.capabilities.sample_rate
        return SentenceAudio(join_phrases([a.samples for a in said], gap_ms / 1000, sr), sr, said[0].meta)
