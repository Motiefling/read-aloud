"""The per-section document: block text for each stage, kept in one JSON file per section
next to the audio (settled decision 1). Block ids are stable from source to audio."""

from __future__ import annotations

from dataclasses import dataclass, field

DOC_FORMAT = "section/v1"


@dataclass(frozen=True, slots=True)
class Block:
    id: str
    text: str


@dataclass(frozen=True, slots=True)
class TextLayer:
    """One stage's text. ``alignment='blocks'``: ``blocks`` match the source block ids.
    ``alignment='none'``: no block mapping (migrated translations, decision 7); the whole
    text is in ``text``."""
    lang: str
    alignment: str = "blocks"
    blocks: tuple[Block, ...] = ()
    text: str | None = None

    def full_text(self, sep: str = "\n") -> str:
        return self.text if self.text is not None else sep.join(b.text for b in self.blocks)


@dataclass(frozen=True, slots=True)
class SectionDoc:
    work_id: str
    section_id: str
    source: TextLayer
    translation: TextLayer | None = None
    speech: TextLayer | None = None
    meta: dict = field(default_factory=dict)

    @property
    def reading(self) -> TextLayer | None:
        """What a person reads: the translation, or the source itself if it was prepared without one."""
        return self.source if self.translation is None and self.speech is not None else self.translation
