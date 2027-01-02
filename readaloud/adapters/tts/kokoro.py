"""``TTSEngine`` on Kokoro (hexgrad/kokoro, KPipeline), one sentence per call.

A preset with one voice uses it by id; a mix is the weighted sum of the voice tensors
(``supports_voice_mix``). The first half of a voice tensor makes the sound of the voice and the second its rhythm
and melody, so ``delivery`` swaps in the second half of another voice. Text becomes sounds by American or British
rules (``pronunciation``), with one pipeline for each and one model for both. Loaded lazily on first use, ``unload``
frees the GPU (gaming mode).
"""

from __future__ import annotations

import logging
import re
import threading
import warnings

import numpy as np

from ...base.models import VoicePreset
from ...core.ports.tts import SentenceAudio, TTSCapabilities

LANG_CODES = {"en-us": "a", "en-gb": "b"}      # pronunciation -> Kokoro's name for it
RHYTHM = 128                                   # where the second half of a voice tensor starts
_PRONOUNCEABLE = re.compile(r"\w", re.UNICODE)


class KokoroEngine:
    id = "kokoro"

    def __init__(self, *, lang_code: str = "a", device: str = "cuda", sample_rate: int = 24000,
                 cpu_threads: int = 0) -> None:
        """``cpu_threads``: PyTorch's CPU thread count, set when the model loads (process-wide;
        0 leaves PyTorch's default). On CUDA, 1 is as fast and leaves the cores free."""
        self.lang_code, self.device, self.cpu_threads = lang_code, device, cpu_threads
        self.capabilities = TTSCapabilities(languages=("en",), supports_voice_mix=True, sample_rate=sample_rate,
                                            voice_features=frozenset({"delivery", *(f"pronunciation:{p}" for p in LANG_CODES)}))
        self._pipelines: dict[str, object] = {}       # by language code; they share one model
        self._voices: dict[str, object] = {}
        self._lock = threading.Lock()

    def version(self) -> str:
        import kokoro
        return f"kokoro {getattr(kokoro, '__version__', '?')}"

    def _load(self, pronunciation: str = ""):
        code = LANG_CODES[pronunciation] if pronunciation else self.lang_code
        if not self._pipelines:
            for name in ("phonemizer", "phonemizer.backend", "phonemizer.backend.espeak"):
                logging.getLogger(name).setLevel(logging.CRITICAL)
            warnings.filterwarnings("ignore", message=r".*words count mismatch.*")
            if self.cpu_threads > 0:
                import torch
                torch.set_num_threads(self.cpu_threads)
        if code not in self._pipelines:
            from kokoro import KPipeline
            other = next(iter(self._pipelines.values()), None)
            self._pipelines[code] = KPipeline(lang_code=code, device=self.device) if other is None \
                else KPipeline(lang_code=code, model=other.model)
        return self._pipelines[code]

    @property
    def loaded(self) -> bool:
        return bool(self._pipelines)

    def _voice(self, preset: VoicePreset, pipe):
        if len(preset.voices) == 1 and not preset.delivery:
            return preset.voices[0].id
        key = "|".join([*(f"{v.id}:{v.weight}" for v in preset.voices), preset.delivery])
        if key not in self._voices:
            total = sum(v.weight for v in preset.voices)
            mix = sum(pipe.load_voice(v.id) * (v.weight / total) for v in preset.voices)     # a new tensor
            if preset.delivery:
                mix[..., RHYTHM:] = pipe.load_voice(preset.delivery)[..., RHYTHM:]
            self._voices[key] = mix
        return self._voices[key]

    def synthesize(self, text: str, preset: VoicePreset) -> SentenceAudio:
        sr = self.capabilities.sample_rate
        if not text.strip() or not _PRONOUNCEABLE.search(text):
            return SentenceAudio(np.zeros(0, dtype=np.float32), sr, {"skipped": "unpronounceable"})
        with self._lock:
            pipe = self._load(preset.pronunciation)
            parts = [r.audio for r in pipe(text, voice=self._voice(preset, pipe), speed=preset.speed, split_pattern=None)
                     if r.audio is not None]
        if not parts:
            return SentenceAudio(np.zeros(0, dtype=np.float32), sr, {"empty": True})
        import torch
        return SentenceAudio(torch.cat(parts, dim=-1).cpu().numpy().astype(np.float32), sr)

    def unload(self) -> None:
        with self._lock:
            self._pipelines.clear()
            self._voices.clear()
            try:
                import torch
                torch.cuda.empty_cache()
            except Exception:
                pass
