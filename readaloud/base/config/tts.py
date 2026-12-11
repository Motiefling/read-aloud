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
