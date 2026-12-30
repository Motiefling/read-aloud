"""Validate-stage thresholds (proposal section 9.1). Defaults are the values the regression
analysis used; core.validation.ValidationConfig is built from these."""

from __future__ import annotations

from pydantic import BaseModel


class ValidationSettings(BaseModel):
    min_words_per_cjk: float = 0.3
    min_cjk_for_short: int = 40
    length_band: tuple[float, float] = (1.2, 8.0)
    length_band_min_source: int = 10
    pinyin_mode_density: float = 0.01
    pinyin_mode_min_chars: int = 60
    near_duplicate_min_chars: int = 40
    near_duplicate_ratio: float = 0.9
    repeated_min_count: int = 3
