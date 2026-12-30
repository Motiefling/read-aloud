"""Turning the old app's text files into a SectionDoc (decisions 5 and 7).

The old ``.zh.txt`` is one paragraph per line; it becomes source blocks ``s<ordinal>.b<n>``
(blank lines dropped, each line kept exactly). The old ``.en.txt`` doesn't map
paragraph-for-paragraph to the source, so it is kept whole as an unaligned translation.
"""

from __future__ import annotations

from ....base.ids import block_id
from ....base.models import Block, SectionDoc, TextLayer


def split_paragraphs(text: str) -> list[str]:
    return [line for line in text.splitlines() if line.strip()]


def legacy_doc(work_id: str, section_id: str, ordinal: int, zh_text: str, en_text: str | None, *,
               source_lang: str = "zh", target_lang: str = "en") -> SectionDoc:
    blocks = tuple(Block(block_id(ordinal, i), p) for i, p in enumerate(split_paragraphs(zh_text), 1))
    translation = TextLayer(lang=target_lang, alignment="none", text=en_text) if en_text is not None else None
    return SectionDoc(work_id=work_id, section_id=section_id, source=TextLayer(lang=source_lang, blocks=blocks),
                      translation=translation, meta={"from": "legacy files"})
