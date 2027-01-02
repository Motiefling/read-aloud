"""A sentence cut where a voice pauses within it (``Pauses.phrase_ms``): after a comma, semicolon or colon and around
a dash, keeping the punctuation, which shapes how the phrase ends. Copied from CALVIN's voice workbench
(calvin/voice/cadence.py); sentences and paragraphs are cut by speech prep here."""

from __future__ import annotations

import re

_CLOSERS = "\"'\u201d\u2019)\\]"  # quotes and brackets that can follow the punctuation
_COMMA = re.compile(rf"[,;:\u2014][{_CLOSERS}]*(\s+)|(\s+)(?=\u2014)|(\s+[-\u2013]\s+)")


def phrases(sentence: str) -> list[str]:
    out, start = [], 0
    for m in _COMMA.finditer(sentence):
        g = next(i for i in (1, 2, 3) if m.group(i) is not None)
        out.append(sentence[start:m.start(g)])
        start = m.end(g)
    return [p.strip() for p in (*out, sentence[start:]) if p.strip()]
