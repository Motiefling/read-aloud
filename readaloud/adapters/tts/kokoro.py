"""``TTSEngine`` on Kokoro (hexgrad/kokoro, KPipeline), one sentence per call.

A preset with one voice uses it by id; a mix is the weighted sum of the voice tensors
(``supports_voice_mix``). Loaded lazily on first use, ``unload`` frees the GPU (gaming mode).
"""

from __future__ import annotations

import logging
import re
import threading
import warnings

import numpy as np

from ...base.models import VoicePreset
from ...core.ports.tts import SentenceAudio, TTSCapabilities

_PRONOUNCEABLE = re.compile(r"\w", re.UNICODE)


class KokoroEngine:
    id = "kokoro"

    def __init__(self, *, lang_code: str = "a", device: str = "cuda", sample_rate: int = 24000,
                 cpu_threads: int = 0) -> None:
        """``cpu_threads``: PyTorch's CPU thread count, set when the model loads (process-wide;
        0 leaves PyTorch's default). On CUDA, 1 is as fast and leaves the cores free."""
        self.lang_code, self.device, self.cpu_threads = lang_code, device, cpu_threads
        self.capabilities = TTSCapabilities(languages=("en",), supports_voice_mix=True, sample_rate=sample_rate)
        self._pipeline = None
        self._voices: dict[str, object] = {}
        self._lock = threading.Lock()

    def version(self) -> str:
        import kokoro
        return f"kokoro {getattr(kokoro, '__version__', '?')}"

    def _load(self):
        if self._pipeline is None:
            for name in ("phonemizer", "phonemizer.backend", "phonemizer.backend.espeak"):
                logging.getLogger(name).setLevel(logging.CRITICAL)
            warnings.filterwarnings("ignore", message=r".*words count mismatch.*")
            if self.cpu_threads > 0:
                import torch
                torch.set_num_threads(self.cpu_threads)
            from kokoro import KPipeline
            self._pipeline = KPipeline(lang_code=self.lang_code, device=self.device)
        return self._pipeline

    @property
    def loaded(self) -> bool:
        return self._pipeline is not None

    def _voice(self, preset: VoicePreset):
        if len(preset.voices) == 1:
            return preset.voices[0].id
        key = "|".join(f"{v.id}:{v.weight}" for v in preset.voices)
        if key not in self._voices:
            pipe = self._load()
            total = sum(v.weight for v in preset.voices)
            self._voices[key] = sum(pipe.load_voice(v.id) * (v.weight / total) for v in preset.voices)
        return self._voices[key]

    def synthesize(self, text: str, preset: VoicePreset) -> SentenceAudio:
        sr = self.capabilities.sample_rate
        if not text.strip() or not _PRONOUNCEABLE.search(text):
            return SentenceAudio(np.zeros(0, dtype=np.float32), sr, {"skipped": "unpronounceable"})
        with self._lock:
            pipe = self._load()
            parts = [r.audio for r in pipe(text, voice=self._voice(preset), speed=preset.speed, split_pattern=None)
                     if r.audio is not None]
        if not parts:
            return SentenceAudio(np.zeros(0, dtype=np.float32), sr, {"empty": True})
        import torch
        return SentenceAudio(torch.cat(parts, dim=-1).cpu().numpy().astype(np.float32), sr)

    def unload(self) -> None:
        with self._lock:
            self._pipeline = None
            self._voices.clear()
            try:
                import torch
                torch.cuda.empty_cache()
            except Exception:
                pass
