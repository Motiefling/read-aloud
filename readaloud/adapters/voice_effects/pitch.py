"""Copied from CALVIN's voice workbench (calvin/voice/pitch.py); only the imports differ.

WORLD vocoder pitch stage: flatten the F0 contour, shift it, quantize it, warp the formants.

Listeners hear "human" mostly in the pitch contour, so flattening it turns almost any voice into
a machine while it stays intelligible. WORLD splits speech into three parts per 5 ms frame:
  f0  the pitch (0 on unvoiced frames: s, t, breaths)
  sp  the spectral envelope (the vocal tract shape: formants, i.e. which vowel and whose voice)
  ap  the aperiodicity (how noisy each band is)
We edit f0 and sp, then resynthesize.

All pitch arithmetic is in semitones (log F0), because pitch is heard logarithmically:
    out = mean + target + (1 - flatten) * clip(f0 - mean, +/- limit_swings)    on voiced frames
flatten = 0 keeps the contour, flatten = 1 makes it a single note, flatten < 0 exaggerates it
(see _livelier). limit_swings (0 = off) cuts
the deep dips Kokoro's voices make at phrase ends (creaky voice), which flatten alone only shrinks.

analyze() is the slow part (and is cached by the chain); apply() is cheap-ish (one resynthesis).
"""
from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pyworld

from .settings import Pitch

FRAME_MS = 5.0
LIVELY_RANGE = 6.0  # semitones: exaggeration grows with a swing up to this size, then stays constant


@dataclass
class Analysis:
    f0: np.ndarray      # Hz per frame, 0 = unvoiced
    sp: np.ndarray      # spectral envelope, frames x bins
    ap: np.ndarray      # aperiodicity, frames x bins
    sr: int


def analyze(audio: np.ndarray, sr: int, f0_floor: float = 60.0, f0_ceil: float = 400.0) -> Analysis:
    x = np.ascontiguousarray(audio, dtype=np.float64)
    f0, t = pyworld.dio(x, sr, f0_floor=f0_floor, f0_ceil=f0_ceil, frame_period=FRAME_MS)
    f0 = pyworld.stonemask(x, f0, t, sr)  # refine dio's estimate
    sp = pyworld.cheaptrick(x, f0, t, sr)
    ap = pyworld.d4c(x, f0, t, sr)
    return Analysis(f0, sp, ap, sr)


def to_semitones(hz: np.ndarray) -> np.ndarray:
    return 12.0 * np.log2(hz / 440.0)


def to_hz(semi: np.ndarray) -> np.ndarray:
    return 440.0 * 2.0 ** (semi / 12.0)


def new_contour(f0: np.ndarray, s: Pitch) -> np.ndarray:
    """The processed F0 (Hz, 0 where unvoiced) for settings s."""
    voiced = f0 > 0
    out = np.zeros_like(f0)
    if not voiced.any():
        return out
    semi = to_semitones(f0[voiced])
    mean = semi.mean()
    target = mean + s.target_semitones
    dev = semi - mean
    if s.limit_swings > 0:  # Kokoro's voices often drop into creak at phrase ends: clip those dips
        dev = np.clip(dev, -s.limit_swings, s.limit_swings)
    shaped = target + (_livelier(dev, -s.flatten) if s.flatten < 0 else (1.0 - s.flatten) * dev)
    if s.quantize:
        step = max(s.step_semitones, 0.05)
        shaped = target + np.round((shaped - target) / step) * step  # the grid passes through the target
        shaped = _glide(shaped, voiced, s.glide_ms)
    out[voiced] = to_hz(shaped)
    return out


def _livelier(dev: np.ndarray, amount: float) -> np.ndarray:
    """Widen the melody: amount 0.5 makes ordinary swings 50% bigger. The creaky drops at phrase
    ends (an octave or so) are moved, not multiplied, or they'd sink into a growl."""
    return dev + amount * np.clip(dev, -LIVELY_RANGE, LIVELY_RANGE)


def _glide(semi: np.ndarray, voiced: np.ndarray, glide_ms: float) -> np.ndarray:
    """Smooth the stair steps within each voiced run (a moving average over glide_ms)."""
    n = int(round(glide_ms / FRAME_MS))
    if n < 2:
        return semi
    full = np.zeros(voiced.shape)
    full[voiced] = semi
    out = full.copy()
    kernel = np.ones(n) / n
    # each voiced run separately, so an unvoiced gap doesn't drag the pitch toward zero
    edges = np.flatnonzero(np.diff(np.concatenate([[0], voiced.astype(int), [0]])))
    for a, b in zip(edges[::2], edges[1::2]):
        run = full[a:b]
        if len(run) >= 2:
            padded = np.pad(run, (n // 2, n - 1 - n // 2), mode="edge")
            out[a:b] = np.convolve(padded, kernel, mode="valid")
    return out[voiced]


def warp_formants(sp: np.ndarray, shift_semitones: float) -> np.ndarray:
    """Stretch (+) or squeeze (-) the spectral envelope along frequency. +3 moves every formant up
    by a factor 2**(3/12) ~ 1.19: a smaller vocal tract (more feminine/childlike), -3 a larger one."""
    if abs(shift_semitones) < 1e-6:
        return sp
    alpha = 2.0 ** (shift_semitones / 12.0)
    bins = np.arange(sp.shape[1])
    src = bins / alpha  # output bin k takes the envelope found at k / alpha
    out = np.empty_like(sp)
    for i, frame in enumerate(sp):
        out[i] = np.interp(src, bins, frame, right=frame[-1])
    return out


def apply(a: Analysis, s: Pitch) -> tuple[np.ndarray, np.ndarray]:
    """Resynthesize with settings s. Returns (audio float32, processed F0 per frame)."""
    f0 = new_contour(a.f0, s)
    sp = warp_formants(a.sp, s.formant_shift)
    y = pyworld.synthesize(f0, sp, a.ap, a.sr, frame_period=FRAME_MS)
    return y.astype(np.float32), f0
