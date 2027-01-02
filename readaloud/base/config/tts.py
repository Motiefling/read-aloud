from __future__ import annotations

from pydantic import BaseModel


class TTSSettings(BaseModel):
    """Old app's ``tts`` section. ``voice`` and ``speed`` also define the preset given to
    migrated renders (``legacy-<voice>``, decision 8)."""
    engine: str = "kokoro"
    voice: str = "af_heart"
    speed: float = 1.0
    lang_code: str = "a"
    device: str = "cuda"
    sample_rate: int = 24000
    output_format: str = "mp3"
    pause_between_paragraphs_ms: int = 700
    workbench_voices: str = ""                # worker: the folder where CALVIN's voice workbench saves voices
    say_titles: bool = True                   # a chapter begins with its number and title (the server adds them)
    # New worker only: PyTorch CPU threads for narration (0 = PyTorch's default). On CUDA the
    # extra threads only spin-wait, so render loops in one process fight over cores (PERF_LOG P3).
    cpu_threads: int = 1
