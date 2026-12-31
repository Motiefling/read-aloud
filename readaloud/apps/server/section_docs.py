"""Loading a section's document: from its own file, or from the old app's text files."""

from __future__ import annotations

from functools import partial
from typing import Callable

from ...base.models import SectionDoc
from ...base.vocab import Stage
from .deps import ServerDeps


def doc_reader(s, d: ServerDeps, section, work) -> Callable[[], SectionDoc | None]:
    """Looks up now where the text is; reads it when called. Call it after the session has ended: the text
    is on a network share, and an open session, even one that only reads, can keep others waiting."""
    zh = s.works.stage_record(section.id, Stage.NORMALIZE)
    en = s.works.stage_record(section.id, Stage.TRANSLATE)
    return partial(d.files.load_doc, work.id, section.id, section.ordinal, source_key=zh.output_key if zh else None,
                   translation_key=en.output_key if en and en.state.value == "done" else None,
                   source_lang=work.source_lang, target_lang=work.target_lang)


def section_doc(s, d: ServerDeps, section, work) -> SectionDoc | None:
    return doc_reader(s, d, section, work)()
