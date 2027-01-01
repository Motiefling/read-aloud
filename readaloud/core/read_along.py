"""Read-along: a section's text in the sentences it was narrated in, with their times.

The alignment file has times and lengths but no words, so the sentences are split again here the
way ``render_input`` split them. What is shown is the text itself (the translation, if there is one): the pronunciation rules
respell names for the voice ("Nguyen" -> "Win"), which nobody wants to read, and a text narrated as written
is said without its citations. If the sentences of a
paragraph can't be matched one to one, its narrated text is shown, since the times belong to that.
"""

from __future__ import annotations

from dataclasses import dataclass

from ..base.models import Render, SectionDoc, StageRecord
from .queue.inputs import speech_lines
from .stages import as_written, heading, speech_prep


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


def is_of_this_text(render: Render, prepared: StageRecord | None) -> bool:
    """Whether a render was made from the speech layer the section has now. The first narration notes
    the layer's own hash, "Narrate again" the hash of what the layer was made from."""
    return prepared is not None and render.input_hash in (prepared.output_hash, prepared.input_hash)


def _fits(narrated: list[tuple[str, str]], times: list[dict], *, exact: bool) -> bool:
    """Whether the times can be of these sentences: the same ones per block, each as long as it was. Old
    text has no stored speech layer: a pronunciation rule added since changes a few of its lengths."""
    if not times or [b for b, _ in narrated] != [t["block_id"] for t in times]:
        return False
    same = sum(len(text) == t["chars"] for (_, text), t in zip(narrated, times))
    return same == len(times) if exact else same * 2 > len(times)


def _same_places(block_id: str, plain: list[str], spoken: list[str], rules: list[tuple[str, str]]) -> bool:
    """Whether each sentence as translated is the one spoken in its place. The same number isn't enough: a
    shorter respelling moves the point where a long sentence is cut."""
    return len(plain) == len(spoken) and all(
        p == s or _split(block_id, p, rules)[1] == [s] for p, s in zip(plain, spoken))


def _as_written(doc: SectionDoc, rules: list[tuple[str, str]]) -> dict[str, list[str]]:
    """The sentences to show of the blocks that were prepared by ``as_written``."""
    if doc.translation is not None or doc.speech is None or not any(b.text.endswith("\n") for b in doc.speech.blocks):
        return {}
    return {b: [shown for shown, _ in pairs]
            for b, pairs in as_written.sentences([(b.id, b.text) for b in doc.source.blocks], rules)}


def read_along(doc: SectionDoc, rules: list[tuple[str, str]], alignment: dict | None
               ) -> tuple[list[ReadParagraph], bool]:
    """(paragraphs, whether their sentences have times). ``rules``: the speech-prep rules, as in
    ``render_input``. ``alignment``: only of audio made from this text (``is_of_this_text``) if the
    section has a speech layer."""
    ready = doc.speech is not None and doc.speech.alignment == "blocks"
    shown = {b.id: b.text for b in doc.reading.blocks} if ready and doc.reading else {}
    written = _as_written(doc, rules)
    narrated: list[tuple[str, str]] = []
    paragraphs: list[tuple[str, list[str]]] = []
    silent: set[str] = set()                       # shown, but there is nothing in them to say: a web address, "* * *"
    for block_id, line in speech_lines(doc):
        spoken_line, spoken = _split(block_id, line, [] if ready else rules)
        if not spoken:
            if written and shown.get(block_id, "").strip():
                silent.add(block_id)
                paragraphs.append((block_id, [shown[block_id].strip()]))
            continue
        if (texts := written.get(block_id)) is not None:
            narrated += [(block_id, s) for s in spoken]
            paragraphs.append((block_id, texts if len(texts) == len(spoken) else spoken))
            continue
        plain_line, plain = _split(block_id, shown.get(block_id, line), [])
        same = _same_places(block_id, plain, spoken, rules)
        narrated += [(block_id, s) for s in spoken]
        paragraphs.append((block_id, _to_read(plain_line, plain) if same else _to_read(spoken_line, spoken)))
    times = heading.without((alignment or {}).get("sentences", []))
    timed = _fits(narrated, times, exact=ready)
    spans = iter(times)
    out = []
    now = 0.0
    for block_id, texts in paragraphs:
        if block_id in silent:
            found = [{"start_s": now, "end_s": now} if timed else {}]
        else:
            found = [next(spans) if timed else {} for _ in texts]
        now = found[-1].get("end_s", now)
        out.append(ReadParagraph(block_id, tuple(ReadSentence(t, x.get("start_s"), x.get("end_s"))
                                                 for t, x in zip(texts, found))))
    return out, timed
