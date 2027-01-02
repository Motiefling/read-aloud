"""The settings of each effect. The fields and defaults are those of CALVIN's voice workbench
(calvin/voice/settings.py), whose files are read by ``workbench.py``."""

from __future__ import annotations

from dataclasses import dataclass, fields


@dataclass(frozen=True)
class Pitch:
    """WORLD analysis/resynthesis: the main robot effect."""
    flatten: float = 0.75          # 0 = original contour, 1 = dead flat, below 0 = livelier (-1 = double swings)
    target_semitones: float = 0.0  # offset from the voice's own mean F0, -6 .. +6
    limit_swings: float = 0.0      # 0 = off; else clip each frame to +/- this many semitones from the mean
                                   # before flattening (evens out creaky phrase endings and jumps)
    quantize: bool = False
    step_semitones: float = 1.0    # 0.5 .. 2
    glide_ms: float = 20.0         # 0 .. 50, smoothing between quantized steps
    formant_shift: float = 0.0     # -3 .. +3 semitones of spectral-envelope warp (the androgyny knob)
    f0_floor: float = 60.0         # advanced: F0 search range, Hz
    f0_ceil: float = 400.0


@dataclass(frozen=True)
class Metallic:
    ring_freq: float = 60.0        # Hz, 20 .. 500 (low = buzz, high = shimmer)
    ring_mix: float = 0.12         # 0 .. 0.5
    comb_delay_ms: float = 4.0     # 1 .. 15
    comb_feedback: float = 0.45    # 0 .. 0.9
    comb_mix: float = 0.35         # 0 .. 1
    chorus_mix: float = 0.0        # 0 .. 0.5 (0 = off)


@dataclass(frozen=True)
class Lofi:
    bit_depth: float = 12.0        # 4 .. 16
    sample_rate: float = 16000.0   # Hz, 4000 .. 24000 (sample-and-hold, no anti-aliasing: that's the point)
    mix: float = 0.5               # 0 .. 1


@dataclass(frozen=True)
class ToneEQ:
    highpass_hz: float = 120.0     # 20 .. 600
    lowpass_hz: float = 9000.0     # 2000 .. 12000
    presence_hz: float = 2500.0    # 800 .. 6000
    presence_gain_db: float = 3.0  # -12 .. +12
    presence_q: float = 1.0        # 0.3 .. 4
    tilt_db: float = 0.0           # -6 .. +6: + brightens (highs up, lows down)
    warmth_db: float = 0.0         # 0 .. 9: body, a broad lift around 220 Hz that leaves the highs alone
    deess_db: float = 0.0          # 0 .. 15: the most a harsh "s" is turned down; 0 = off
    deess_hz: float = 5000.0       # advanced: where "s" sounds start, 3000 .. 9000


@dataclass(frozen=True)
class SpeakerEQ:
    """Placeholder for the robot's real speaker, re-tuned on the hardware later."""
    small_speaker_sim: bool = True  # band-pass that roughly sounds like a small salvaged speaker
    low_hz: float = 350.0
    high_hz: float = 6000.0


EFFECTS = {"pitch": Pitch, "metallic": Metallic, "lofi": Lofi, "tone": ToneEQ, "speaker": SpeakerEQ}   # in the workbench's order


def settings_for(op: str, params: dict):
    """The effect's settings object. A name it doesn't know is an error: leaving it out would change the voice."""
    kind = EFFECTS.get(op)
    if kind is None:
        raise ValueError(f"unknown voice effect: {op}")
    unknown = params.keys() - {f.name for f in fields(kind)}
    if unknown:
        raise ValueError(f"unknown settings for the voice effect {op}: {', '.join(sorted(unknown))}")
    return kind(**params)
