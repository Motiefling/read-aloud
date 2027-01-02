"""Render layout and the alignment file (step 13), pure.

Given each sentence's audio length, the section's audio is laid out as

    sentence 0 | gap | sentence 1 | gap | ... | block gap | first sentence of next block ...

with ``sentence_gap_s`` between sentences of one block and ``block_gap_s`` (the old
``pause_between_paragraphs_ms``) between blocks. Each sentence's span runs from where its
audio starts to where the next sentence's starts, and the last ends at the end of the audio,
so the spans are monotone and cover the whole file with no holes; read-along can map any
playback time to a sentence and block. Block spans are the union of their sentences.
"""

from __future__ import annotations

from dataclasses import dataclass

from ...base.models import Pauses

FORMAT = "alignment/v1"


@dataclass(frozen=True)
class Span:
    block_id: str
    index: int
    start_s: float
    end_s: float


@dataclass(frozen=True)
class Gaps:
    """Seconds of silence. ``scene_s``: in all around a line that isn't spoken (***); None: a block like any other."""
    sentence_s: float
    block_s: float
    scene_s: float | None = None

    def for_voice(self, pauses: Pauses | None) -> "Gaps":
        """A voice's own pauses, where it has any."""
        if pauses is None:
            return self
        return Gaps(pauses.sentence_ms / 1000 or self.sentence_s, pauses.paragraph_ms / 1000 or self.block_s,
                    pauses.scene_ms / 1000 or self.scene_s)


def layout(sentences: list[tuple[str, int, float]], *, sentence_gap_s: float, block_gap_s: float,
           scene_gap_s: float | None = None) -> tuple[list[float], list[Span], float]:
    """``sentences``: (block id, index, audio seconds) in order. Returns (silence to insert after
    each sentence, sentence spans, total duration)."""
    gaps: list[float] = []
    for i, (bid, _, _) in enumerate(sentences):
        if i + 1 == len(sentences):
            gaps.append(0.0)
        elif scene_gap_s is not None and sentences[i + 1][0] != bid and not (sentences[i][2] and sentences[i + 1][2]):
            gaps.append(scene_gap_s / 2)       # the other half is on its other side
        else:
            gaps.append(block_gap_s if sentences[i + 1][0] != bid else sentence_gap_s)
    spans, t = [], 0.0
    for (bid, idx, dur), gap in zip(sentences, gaps):
        spans.append(Span(bid, idx, round(t, 4), round(t + dur + gap, 4)))
        t += dur + gap
    return gaps, spans, round(t, 4)


def block_spans(spans: list[Span]) -> list[Span]:
    out: list[Span] = []
    for s in spans:
        if out and out[-1].block_id == s.block_id:
            out[-1] = Span(s.block_id, out[-1].index, out[-1].start_s, s.end_s)
        else:
            out.append(Span(s.block_id, len(out), s.start_s, s.end_s))
    return out


def check_alignment(spans: list[Span], duration_s: float, tol: float = 0.02) -> list[str]:
    """Problems, if any: spans must start at 0, be monotone and contiguous, and end at the
    end of the audio."""
    problems = []
    if not spans:
        return ["no spans"]
    if abs(spans[0].start_s) > tol:
        problems.append(f"first span starts at {spans[0].start_s}")
    for a, b in zip(spans, spans[1:]):
        if b.start_s < a.start_s or a.end_s < a.start_s:
            problems.append(f"not monotone at sentence {b.index}")
        if abs(b.start_s - a.end_s) > tol:
            problems.append(f"hole or overlap before sentence {b.index}")
    if abs(spans[-1].end_s - duration_s) > tol:
        problems.append(f"last span ends at {spans[-1].end_s}, audio at {duration_s}")
    return problems


def alignment_doc(*, work_id: str, section_id: str, audio_key: str, preset_hash: str, duration_s: float,
                  spans: list[Span], texts: dict[int, str]) -> dict:
    return {
        "format": FORMAT, "work_id": work_id, "section_id": section_id, "audio_key": audio_key,
        "preset_hash": preset_hash, "duration_s": duration_s,
        "sentences": [{"block_id": s.block_id, "index": s.index, "start_s": s.start_s, "end_s": s.end_s,
                       "chars": len(texts.get(s.index, ""))} for s in spans],
        "blocks": [{"block_id": b.block_id, "start_s": b.start_s, "end_s": b.end_s} for b in block_spans(spans)],
    }
