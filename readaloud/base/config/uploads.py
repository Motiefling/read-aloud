from __future__ import annotations

from pydantic import BaseModel


class UploadSettings(BaseModel):
    max_mb: int = 200
    max_chapter_chars: int = 60_000                 # about an hour of audio; longer sections are cut between paragraphs
    languages: tuple[str, ...] = ("en", "zh")       # English is narrated as it is, Chinese is translated first
