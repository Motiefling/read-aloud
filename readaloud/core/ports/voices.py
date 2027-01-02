"""Voices people added (DESIGN_LOG D57). Shared by everybody, like replacement rules."""

from __future__ import annotations

from typing import Protocol

from ...base.models import AddedVoice


class VoiceRepository(Protocol):
    def voice(self, voice_id: str) -> AddedVoice | None:
        """Removed ones too: books narrated in them still need their names."""
        ...
    def voices(self) -> list[AddedVoice]: ...       # without removed ones, by name
    def save(self, voice_id: str, name: str, preset_hash: str, now: str) -> None: ...   # new, changed or brought back
    def remove(self, voice_id: str, now: str) -> bool: ...
