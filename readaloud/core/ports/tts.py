"""TTS engine: one sentence in, audio samples out. Adapter: Kokoro.

The engine renders sentence by sentence, so the render stage knows exactly where each
sentence starts and ends in the section's audio (the alignment file, proposal 3.3).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Protocol

from ...base.models import VoicePreset


@dataclass(frozen=True)
class TTSCapabilities:
    languages: tuple[str, ...] = ("en",)
    voices: tuple[str, ...] = ()
    supports_voice_mix: bool = False
    voice_features: frozenset[str] = frozenset()    # of the things a preset can need (``VoicePreset.needs``)
    sample_rate: int = 24000


@dataclass
class SentenceAudio:
    samples: Any                      # 1-D float32 array (numpy), mono, at ``sample_rate``
    sample_rate: int
    meta: dict = field(default_factory=dict)


class TTSEngine(Protocol):
    id: str
    capabilities: TTSCapabilities

    def version(self) -> str: ...
    def synthesize(self, text: str, preset: VoicePreset) -> SentenceAudio:
        """Audio for one sentence (may be empty for unpronounceable text)."""
        ...
    def unload(self) -> None:
        """Free GPU memory (gaming mode)."""
        ...
