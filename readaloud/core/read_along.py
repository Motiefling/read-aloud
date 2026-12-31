"""Read-along: a section's text in the sentences it was narrated in, with their times.

The alignment file has times and lengths but no words, so the sentences are split again here the
way ``render_input`` split them. What is shown is the translation itself: the pronunciation rules
respell names for the voice ("Nguyen" -> "Win"), which nobody wants to read. If a paragraph splits
differently with the rules applied, its narrated text is shown, since the times belong to that.
"""

from __future__ import annotations

from dataclasses import dataclass

from ..base.models import SectionDoc
from .queue.inputs import speech_lines
from .stages import speech_prep


@dataclass(frozen=True)
class ReadSentence:
    text: str
    start_s: float | None = None
    end_s: float | None = None


@dataclass(frozen=True)
class ReadParagraph:
    block_id: str
    sentences: tuple[ReadSentence, ...]


def _split(block_id: str, text: str, rules: list[tuple[str, str]]) -> tuple[str, list[str]]:
    speech, sentences = speech_prep.prepare([(block_id, text)], rules)
    return speech[0][1], [s.text for s in sentences]


def _to_read(line: str, sentences: list[str]) -> list[str]:
    """The same sentences with what the narration drops between them: closing quotes, mostly."""
    starts, end = [], 0
    for s in sentences:
        at = line.find(s, end)
        if at < 0:
            return sentences
        starts.append(at)
        end = at + len(s)
    return [line[a:b].strip() for a, b in zip([0, *starts[1:]], [*starts[1:], len(line)])]


def _fits(narrated: list[tuple[str, str]], times: list[dict]) -> bool:
    """Whether the times are of this text. The same sentences per block, and most of them as long as
    they were: a pronunciation rule added since changes a few lengths, another translation nearly all."""
    if not times or [b for b, _ in narrated] != [t["block_id"] for t in times]:
        return False
    same = sum(len(text) == t["chars"] for (_, text), t in zip(narrated, times))
    return same * 2 > len(times)


def read_along(doc: SectionDoc, rules: list[tuple[str, str]], alignment: dict | None
               ) -> tuple[list[ReadParagraph], bool]:
    """(paragraphs, whether their sentences have times). ``rules``: the speech-prep rules, needed for
    a section without a speech layer (narrated from the old app's text), as in ``render_input``."""
    ready = doc.speech is not None and doc.speech.alignment == "blocks"
    shown = {b.id: b.text for b in doc.translation.blocks} if ready and doc.translation else {}
    narrated: list[tuple[str, str]] = []
    paragraphs: list[tuple[str, list[str]]] = []
    for block_id, line in speech_lines(doc):
        spoken_line, spoken = _split(block_id, line, [] if ready else rules)
        if not spoken:
            continue
        plain_line, plain = _split(block_id, shown.get(block_id, line), [])
        same = len(plain) == len(spoken)
        narrated += [(block_id, s) for s in spoken]
        paragraphs.append((block_id, _to_read(plain_line, plain) if same else _to_read(spoken_line, spoken)))
    times = (alignment or {}).get("sentences", [])
    timed = _fits(narrated, times)
    spans = iter(times)
    out = []
    for block_id, texts in paragraphs:
        found = [next(spans) if timed else {} for _ in texts]
        out.append(ReadParagraph(block_id, tuple(ReadSentence(t, x.get("start_s"), x.get("end_s"))
                                                 for t, x in zip(texts, found))))
    return out, timed
