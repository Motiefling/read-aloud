"""Voice previews: one short clip per voice, made once where the TTS engine runs and served
from storage by the server, which has no engine (DESIGN_LOG D20). A preview is not a stage
output: no work or section owns it, so it isn't recorded in the database."""

from __future__ import annotations

# One entry per sentence, because the engine renders sentence by sentence, as in a chapter.
PREVIEW_SENTENCES = (
    "The night was dark and full of terrors.",
    "She crept along the hallway, her fingers trailing the cold stone wall.",
    "Behind her, footsteps echoed.",
)


def preview_key(engine: str, voice_id: str) -> str:
    """Storage key of a voice's clip."""
    return f"previews/{engine}/{voice_id}.mp3"


def added_preview_key(engine: str, preset_hash: str) -> str:
    """An added voice has a clip for each version, so a new one that the server refuses leaves the old one alone."""
    return preview_key(engine, preset_hash.replace(":", "-"))
