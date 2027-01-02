"""Which effects this machine can make, and making them. The packages are only on the worker's machine."""

from __future__ import annotations

import logging
from importlib import import_module
from typing import TYPE_CHECKING

from ...base.models import PostOp
from .settings import EFFECTS, settings_for

if TYPE_CHECKING:                      # the server reads voice files with this package, and may not have numpy
    import numpy as np

log = logging.getLogger(__name__)
PACKAGES = {"pitch": ("pyworld",)}                 # the others need:
OTHERS = ("pedalboard", "scipy")
SHORTEST_S = 0.02


def _installed(op: str) -> bool:
    """By importing them: a package that is there and doesn't load can't make anything either."""
    try:
        for p in PACKAGES.get(op, OTHERS):
            import_module(p)
    except Exception as e:
        log.warning("no voice effect %s on this machine: %s", op, e)
        return False
    return True


class WorkbenchEffects:
    def __init__(self) -> None:
        self.supported = frozenset(op for op in EFFECTS if _installed(op))

    def apply(self, samples: np.ndarray, sample_rate: int, post: tuple[PostOp, ...]) -> np.ndarray:
        import numpy as np
        steps = [(p.op, settings_for(p.op, p.params)) for p in post]
        missing = sorted({op for op, _ in steps} - self.supported)
        if missing:
            raise ValueError(f"this machine can't make the voice effects {', '.join(missing)}: packages are missing (requirements.txt)")
        y = np.asarray(samples, dtype=np.float32)
        if y.size < SHORTEST_S * sample_rate:
            return y                 # no sound anybody would hear as a voice, and the filters need some length
        for op, settings in steps:
            y = _make(op, y, sample_rate, settings)
        return y


def _make(op: str, y: np.ndarray, sr: int, s) -> np.ndarray:
    if op == "pitch":
        from . import pitch
        return pitch.apply(pitch.analyze(y, sr, s.f0_floor, s.f0_ceil), s)[0]
    from . import timbre
    return {"metallic": timbre.metallic, "lofi": timbre.lofi, "tone": timbre.tone_eq, "speaker": timbre.speaker_eq}[op](y, sr, s)
