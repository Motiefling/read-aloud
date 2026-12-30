"""Gaming mode (decision F): pause read-aloud's GPU work when Port wants the GPU.

Two triggers:
1. **Manual**: ``set_manual(True/False)`` from the control endpoint or the ``gaming`` command;
   ``set_manual(None)`` hands control back to the automatic trigger.
2. **Automatic**: VRAM used by *other* programs above ``threshold_mb`` pauses at once; it
   resumes only after others' use has stayed below the threshold for ``resume_after_s``.

How "others' VRAM" is measured. Windows (WDDM) doesn't report VRAM per process: nvidia-smi
shows ``[N/A]`` for every process. So the worker reads the whole device's used memory and
subtracts what it knows it holds itself:

    others = device_used - baseline - own

- ``baseline``: device use with nothing of ours loaded (desktop compositor, browsers: ~1.5-3 GB
  on this PC), read when the worker starts and afterwards only ever lowered, when a reading
  with nothing of ours loaded is lower still. Never raised: raising it while a game runs would
  hide the game and end the pause;
- ``own``: the worker's footprint, the device-use change measured around each of its own
  transitions (vLLM start: +~19 GB, sleep: down to +~1.2 GB, Kokoro load: +~1 GB).

Limits: a game already running when the worker starts is part of the baseline, so it never
triggers the pause (set ``worker.gaming.baseline_vram_mb`` in config, or restart the worker without it). Background programs that grow or shrink while ours is loaded are counted as
"others" (a browser opening a video adds a few hundred MB, which is why the threshold is
GB-sized); readings during our own transitions are meaningless, so ``settle(until)``
ignores them for a moment; and anything that frees memory on its own (a game minimised) can
end the pause early after the hold time. CALVIN, being another program, counts as "others",
so it pauses read-aloud while loaded, as intended.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass
class GamingMode:
    threshold_mb: float = 6000
    resume_after_s: float = 300
    auto: bool = True
    manual: bool | None = None          # None = automatic
    auto_paused: bool = False
    below_since: float | None = None
    settle_until: float = 0.0
    last_others_mb: float | None = None

    @property
    def paused(self) -> bool:
        return self.manual if self.manual is not None else self.auto_paused

    @property
    def reason(self) -> str:
        if self.manual is True:
            return "manual"
        if self.manual is False:
            return "manual off"
        if self.auto_paused:
            return f"other programs use {self.last_others_mb:.0f} MB of VRAM" if self.last_others_mb is not None else "auto"
        return "running"

    def set_manual(self, on: bool | None) -> None:
        self.manual = on

    def settle(self, until: float) -> None:
        """Ignore readings until ``until`` (our own load/unload is moving the numbers). Sets the
        window rather than extending it: after a transition the caller shortens it to a few seconds."""
        self.settle_until = until

    def observe(self, now: float, others_mb: float) -> bool:
        """Feed one reading of others' VRAM; returns ``paused``."""
        if now < self.settle_until or not self.auto:
            return self.paused
        self.last_others_mb = others_mb
        if others_mb > self.threshold_mb:
            self.auto_paused = True
            self.below_since = None
        elif self.auto_paused:
            if self.below_since is None:
                self.below_since = now
            elif now - self.below_since >= self.resume_after_s:
                self.auto_paused = False
                self.below_since = None
        return self.paused


@dataclass
class VramAccount:
    """Keeps ``baseline`` and ``own`` so that ``others(device_used)`` can be computed."""
    baseline_mb: float = 0.0
    own_mb: float = 0.0

    def others(self, device_used_mb: float) -> float:
        return max(0.0, device_used_mb - self.baseline_mb - self.own_mb)

    def measure_transition(self, before_mb: float, after_mb: float) -> None:
        """Our own load (+) or unload (-) moved device use from ``before`` to ``after``."""
        self.own_mb = max(0.0, self.own_mb + (after_mb - before_mb))

    started: bool = False

    def start(self, device_used_mb: float, baseline_override_mb: float | None = None) -> None:
        self.baseline_mb = baseline_override_mb if baseline_override_mb is not None else device_used_mb
        self.own_mb, self.started = 0.0, True

    def nothing_loaded(self, device_used_mb: float) -> None:
        """Ours is fully unloaded: own is 0, and the baseline may only go down."""
        self.own_mb = 0.0
        self.baseline_mb = min(self.baseline_mb, device_used_mb) if self.started else device_used_mb
        self.started = True
