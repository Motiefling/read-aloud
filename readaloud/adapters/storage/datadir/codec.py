"""SectionDoc <-> JSON (format ``section/v1``)."""

from __future__ import annotations

import json
from typing import Any

from ....base.ids import content_hash
from ....base.models import Block, SectionDoc, TextLayer
from ....base.models.section_doc import DOC_FORMAT


def _layer(l: TextLayer | None) -> dict[str, Any] | None:
    if l is None:
        return None
    d: dict[str, Any] = {"lang": l.lang, "alignment": l.alignment, "blocks": [{"id": b.id, "text": b.text} for b in l.blocks]}
    if l.text is not None:
        d["text"] = l.text
    return d


def _unlayer(d: dict[str, Any] | None) -> TextLayer | None:
    if d is None:
        return None
    return TextLayer(lang=d["lang"], alignment=d.get("alignment", "blocks"), text=d.get("text"),
                     blocks=tuple(Block(b["id"], b["text"]) for b in d.get("blocks", [])))


def to_dict(doc: SectionDoc) -> dict[str, Any]:
    return {"format": DOC_FORMAT, "work_id": doc.work_id, "section_id": doc.section_id,
            "source": _layer(doc.source), "translation": _layer(doc.translation), "speech": _layer(doc.speech),
            "meta": doc.meta}


def from_dict(d: dict[str, Any]) -> SectionDoc:
    if d.get("format") != DOC_FORMAT:
        raise ValueError(f"unknown section document format {d.get('format')!r}")
    return SectionDoc(work_id=d["work_id"], section_id=d["section_id"], source=_unlayer(d["source"]),
                      translation=_unlayer(d.get("translation")), speech=_unlayer(d.get("speech")),
                      meta=d.get("meta", {}))


def dumps(doc: SectionDoc) -> str:
    return json.dumps(to_dict(doc), ensure_ascii=False, indent=1, sort_keys=True) + "\n"


def doc_hash(doc: SectionDoc) -> str:
    return content_hash(to_dict(doc))
