"""One section's audio: sentences -> MP3 + alignment file on the shared data dir (decision 6:
the worker writes audio, the server records its key)."""

from __future__ import annotations

import json
import time
from dataclasses import dataclass
from pathlib import Path

from ...base.models import VoicePreset
from ...core.ports.tts import TTSEngine
from ...core.stages import render as R
from ...adapters.audio.assemble import concat, encode_mp3


@dataclass
class Rendered:
    audio_key: str
    alignment_key: str
    duration_s: float
    bytes: int
    spans: list[R.Span]
    problems: list[str]
    synth_s: float
    sentences: int
    empty_sentences: int


def _write_atomic(path: Path, text: str) -> None:
    """Temp name, then rename: if the share drops out mid-write, no half file has the final name."""
    tmp = path.with_name(path.name + ".part")
    tmp.write_text(text, encoding="utf-8")
    tmp.replace(path)


def keys(work_id: str, section_id: str, preset_hash: str) -> tuple[str, str]:
    stem = f"audio/{work_id}/{section_id}/{preset_hash.replace(':', '-')}"
    return stem + ".mp3", stem + ".align.json"


def render_section(engine: TTSEngine, preset: VoicePreset, sentences: list[tuple[str, int, str]], *, data_dir: Path,
                   work_id: str, section_id: str, preset_hash: str, sentence_gap_s: float = 0.15,
                   block_gap_s: float = 0.7, should_stop=lambda: False) -> Rendered:
    """``sentences``: (block id, index, text). ``should_stop`` is checked between sentences
    (gaming mode); it raises ``InterruptedError`` if it returns true."""
    sr = engine.capabilities.sample_rate
    clips, timed, texts, empty = [], [], {}, 0
    t0 = time.perf_counter()
    for bid, idx, text in sentences:
        if should_stop():
            raise InterruptedError("paused")
        a = engine.synthesize(text, preset)
        empty += a.samples.size == 0
        clips.append(a.samples)
        timed.append((bid, idx, a.samples.size / sr))
        texts[idx] = text
    synth_s = time.perf_counter() - t0
    own = R.Gaps(sentence_gap_s, block_gap_s).for_voice(preset.pauses)
    gaps, spans, total = R.layout(timed, sentence_gap_s=own.sentence_s, block_gap_s=own.block_s, scene_gap_s=own.scene_s)
    audio = concat(clips, gaps, sr)
    duration = audio.size / sr
    audio_key, align_key = keys(work_id, section_id, preset_hash)
    size = encode_mp3(audio, sr, data_dir / audio_key)
    doc = R.alignment_doc(work_id=work_id, section_id=section_id, audio_key=audio_key, preset_hash=preset_hash,
                          duration_s=round(duration, 4), spans=spans, texts=texts)
    _write_atomic(data_dir / align_key, json.dumps(doc, indent=1))
    return Rendered(audio_key, align_key, round(duration, 3), size, spans, R.check_alignment(spans, duration),
                    round(synth_s, 2), len(sentences), empty)
