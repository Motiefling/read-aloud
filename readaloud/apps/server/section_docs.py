"""Loading a section's document: from its own file, or from the old app's text files."""

from __future__ import annotations

from ...base.vocab import Stage
from .deps import ServerDeps


def section_doc(s, d: ServerDeps, section, work):
    zh = s.works.stage_record(section.id, Stage.NORMALIZE)
    en = s.works.stage_record(section.id, Stage.TRANSLATE)
    return d.files.load_doc(work.id, section.id, section.ordinal, source_key=zh.output_key if zh else None,
                            translation_key=en.output_key if en and en.state.value == "done" else None,
                            source_lang=work.source_lang, target_lang=work.target_lang)
