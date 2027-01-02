"""Put sentence audio together and encode it.

``concat``: sentences with the silence the layout asks for after each, then peak-normalised
to just under 0 dBFS (Kokoro's raw output is quiet; the old app did the same).
``encode_mp3``: WAV -> MP3 with ffmpeg (libmp3lame VBR q2, ~190 kbps, as the old app).
"""

from __future__ import annotations

import subprocess
import tempfile
from pathlib import Path

import numpy as np

# Windows only (0 elsewhere): Ctrl+C in the worker's window would otherwise kill ffmpeg mid-chapter.
NEW_GROUP = getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)


def concat(samples: list[np.ndarray], gaps_s: list[float], sample_rate: int) -> np.ndarray:
    parts: list[np.ndarray] = []
    for s, gap in zip(samples, gaps_s):
        parts.append(s.astype(np.float32))
        if gap > 0:
            parts.append(np.zeros(int(round(gap * sample_rate)), dtype=np.float32))
    audio = np.concatenate(parts) if parts else np.zeros(0, dtype=np.float32)
    peak = float(np.max(np.abs(audio))) if audio.size else 0.0
    return audio * (0.99 / peak) if peak > 0 else audio


def trim_silence(audio: np.ndarray, sample_rate: int, threshold_db: float = -45.0, pad_ms: float = 15.0) -> np.ndarray:
    """Without leading and trailing silence (below ``threshold_db`` relative to the peak), keeping ``pad_ms``."""
    peak = float(np.max(np.abs(audio))) if audio.size else 0.0
    if peak <= 0:
        return audio[:0]
    loud = np.flatnonzero(np.abs(audio) > peak * 10 ** (threshold_db / 20))
    pad = int(sample_rate * pad_ms / 1000)
    return audio[max(loud[0] - pad, 0): loud[-1] + pad + 1]


def join_phrases(samples: list[np.ndarray], gap_s: float, sample_rate: int) -> np.ndarray:
    """Exactly ``gap_s`` between the phrases, whatever silence the engine put around them."""
    gap = np.zeros(int(sample_rate * gap_s), dtype=np.float32)
    out: list[np.ndarray] = []
    for s in samples:
        s = trim_silence(s.astype(np.float32), sample_rate)
        if s.size:
            out += [gap, s] if out else [s]
    return np.concatenate(out) if out else np.zeros(0, dtype=np.float32)


def encode_mp3(audio: np.ndarray, sample_rate: int, out_path: Path, quality: int = 2) -> int:
    """Write ``out_path``; returns its size in bytes."""
    import soundfile as sf
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory() as tmp:
        wav = Path(tmp) / "audio.wav"
        sf.write(str(wav), audio, sample_rate)
        tmp_mp3 = out_path.with_suffix(".part.mp3")
        r = subprocess.run(["ffmpeg", "-y", "-loglevel", "error", "-i", str(wav), "-codec:a", "libmp3lame",
                            "-qscale:a", str(quality), "-vn", str(tmp_mp3)], capture_output=True, text=True, timeout=600,
                           creationflags=NEW_GROUP)
        if r.returncode != 0:
            raise RuntimeError(f"ffmpeg failed (exit {r.returncode}): {r.stderr[:500]}")
        tmp_mp3.replace(out_path)
    return out_path.stat().st_size
