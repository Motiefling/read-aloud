"""Copied from CALVIN's voice workbench (calvin/voice/effects.py), without its loudness stage: a chapter is
levelled as a whole when it is put together, and sentence by sentence a whisper would be as loud as a shout.

Each function is pure: (audio, sample rate, settings) -> audio, float32 mono."""
from __future__ import annotations

import numpy as np
import pedalboard as pb
from scipy.signal import butter, lfilter, sosfiltfilt

from .settings import Lofi, Metallic, SpeakerEQ, ToneEQ


def _f32(x: np.ndarray) -> np.ndarray:
    return np.ascontiguousarray(x, dtype=np.float32)


def _board(audio: np.ndarray, sr: int, plugins: list) -> np.ndarray:
    return _f32(pb.Pedalboard(plugins)(_f32(audio), sr))


# ---------------------------------------------------------------- metallic

def ring_mod(audio: np.ndarray, sr: int, freq: float, mix: float) -> np.ndarray:
    """Multiply by a sine: every frequency f becomes f +/- freq, which no throat can do. Low freq
    = a buzz (the classic Dalek), high = a shimmer."""
    if mix <= 0:
        return audio
    t = np.arange(len(audio)) / sr
    return _f32((1 - mix) * audio + mix * audio * np.sin(2 * np.pi * freq * t))


def comb(audio: np.ndarray, sr: int, delay_ms: float, feedback: float, mix: float) -> np.ndarray:
    """Feedback comb filter, y[n] = x[n] + fb * y[n - D]: resonances every 1/D Hz, the sound of a
    voice inside a small metal can."""
    if mix <= 0:
        return audio
    d = max(int(round(sr * delay_ms / 1000)), 1)
    fb = float(np.clip(feedback, 0.0, 0.95))
    a = np.zeros(d + 1)
    a[0], a[d] = 1.0, -fb
    wet = lfilter([1.0 - fb], a, audio)  # (1 - fb) keeps the resonance peaks from blowing up
    return _f32((1 - mix) * audio + mix * wet)


def metallic(audio: np.ndarray, sr: int, s: Metallic) -> np.ndarray:
    y = ring_mod(audio, sr, s.ring_freq, s.ring_mix)
    y = comb(y, sr, s.comb_delay_ms, s.comb_feedback, s.comb_mix)
    if s.chorus_mix > 0:
        y = _board(y, sr, [pb.Chorus(rate_hz=0.8, depth=0.15, centre_delay_ms=7.0, feedback=0.0, mix=s.chorus_mix)])
    return y


# ---------------------------------------------------------------- lo-fi

def lofi(audio: np.ndarray, sr: int, s: Lofi) -> np.ndarray:
    """Fewer bits (quantization hiss) and a lower sample rate by sample-and-hold, with no
    anti-aliasing filter on purpose: the aliasing is the old-hardware grit."""
    if s.mix <= 0:
        return audio
    y = audio.astype(np.float64)
    hold = max(int(round(sr / max(s.sample_rate, 1.0))), 1)
    if hold > 1:
        y = np.repeat(y[::hold], hold)[: len(y)]
    levels = 2 ** (int(np.clip(round(s.bit_depth), 2, 24)) - 1)
    y = np.round(y * levels) / levels
    return _f32((1 - s.mix) * audio + s.mix * y)


# ---------------------------------------------------------------- EQ

def tone_eq(audio: np.ndarray, sr: int, s: ToneEQ) -> np.ndarray:
    nyq = sr / 2 * 0.98
    plugins = [pb.HighpassFilter(cutoff_frequency_hz=float(np.clip(s.highpass_hz, 10, nyq))),
               pb.LowpassFilter(cutoff_frequency_hz=float(np.clip(s.lowpass_hz, 100, nyq)))]
    if s.presence_gain_db:
        plugins.append(pb.PeakFilter(cutoff_frequency_hz=float(np.clip(s.presence_hz, 50, nyq)),
                                     gain_db=s.presence_gain_db, q=max(s.presence_q, 0.1)))
    if s.tilt_db:  # a seesaw around 1 kHz
        plugins += [pb.LowShelfFilter(cutoff_frequency_hz=1000.0, gain_db=-s.tilt_db / 2),
                    pb.HighShelfFilter(cutoff_frequency_hz=1000.0, gain_db=s.tilt_db / 2)]
    if s.warmth_db:  # the chest of a voice; tilt's seesaw would dull the highs too
        plugins.append(pb.PeakFilter(cutoff_frequency_hz=220.0, gain_db=s.warmth_db, q=0.7))
    return deess(_board(audio, sr, plugins), sr, s.deess_db, s.deess_hz)  # last: the EQ above can sharpen an "s"


DEESS_SHARE_DB = -10.0  # the highs count as an "s" once they're within this of the whole signal


def deess(audio: np.ndarray, sr: int, amount_db: float, split_hz: float) -> np.ndarray:
    """Turn the highs down only while an "s" sounds. An "s" is nearly all highs and a vowel has
    almost none, so the highs' share of the signal finds them at any volume."""
    if amount_db <= 0 or len(audio) < 64:
        return audio
    x = audio.astype(np.float64)
    sos = butter(2, float(np.clip(split_hz, 1000, sr / 2 * 0.9)), "highpass", fs=sr, output="sos")
    highs = sosfiltfilt(sos, x)  # forward and back: no phase shift, so it can be subtracted cleanly
    n = max(int(sr * 0.008), 1)
    window = np.hanning(n + 2)[1:-1]
    window /= window.sum()
    level = lambda y: np.convolve(y ** 2, window, mode="same") + 1e-12
    over_db = 10 * np.log10(level(highs) / level(x)) - DEESS_SHARE_DB
    cut_db = np.convolve(np.clip(over_db * 2, 0, amount_db), window, mode="same")  # full cut 5-8 dB over
    return _f32(x - highs * (1 - 10 ** (-cut_db / 20)))


def speaker_eq(audio: np.ndarray, sr: int, s: SpeakerEQ) -> np.ndarray:
    """Placeholder for the robot's speaker. For now only a "small speaker" band-pass: no bass,
    rolled-off highs, a little honk in the mids."""
    if not s.small_speaker_sim:
        return audio
    nyq = sr / 2 * 0.98
    return _board(audio, sr, [
        # pedalboard's high-pass is first order (6 dB/octave); two in a row give a steeper 12 dB/octave
        pb.HighpassFilter(cutoff_frequency_hz=float(np.clip(s.low_hz, 20, nyq))),
        pb.HighpassFilter(cutoff_frequency_hz=float(np.clip(s.low_hz, 20, nyq))),
        pb.LowpassFilter(cutoff_frequency_hz=float(np.clip(s.high_hz, 200, nyq))),
        pb.PeakFilter(cutoff_frequency_hz=1200.0, gain_db=3.0, q=1.2),
    ])
