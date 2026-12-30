"""When the translation engine runs (decision E), as a pure state machine.

    stopped --work arrives--> starting --healthy--> awake
    awake --idle sleep_after_s--> asleep --idle stop_after_s (since last work)--> stopped
    asleep --work arrives--> awake (wake: ~1 s)
    paused (gaming mode): no new work; once in-flight work is done, awake -> asleep at once

``decide`` returns the next action for the worker to carry out ('start', 'wake', 'sleep',
'stop' or None); the worker reports the outcome with ``started`` / ``woke`` / ``slept`` /
``stopped`` / ``failed``. Times are seconds from any monotonic clock.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum


class EngineState(str, Enum):
    STOPPED = "stopped"
    STARTING = "starting"
    AWAKE = "awake"
    ASLEEP = "asleep"


@dataclass
class EngineLifecycle:
    sleep_after_s: float = 300
    stop_after_s: float = 1800
    state: EngineState = EngineState.STOPPED
    last_busy: float | None = None

    def decide(self, now: float, *, want: bool, busy: bool, paused: bool = False) -> str | None:
        """``want``: there is (or may be) work to lease; ``busy``: requests are in flight."""
        if busy:
            self.last_busy = now
        if self.state is EngineState.STARTING:
            return None
        if paused:
            if self.state is EngineState.AWAKE and not busy:
                return "sleep"
            return None
        if want:
            if self.state is EngineState.STOPPED:
                return "start"
            if self.state is EngineState.ASLEEP:
                return "wake"
            return None
        if busy or self.last_busy is None:
            return None
        idle = now - self.last_busy
        if self.state in (EngineState.AWAKE, EngineState.ASLEEP) and idle >= self.stop_after_s:
            return "stop"
        if self.state is EngineState.AWAKE and idle >= self.sleep_after_s:
            return "sleep"
        return None

    # outcomes reported by the worker
    def starting(self, now: float) -> None:
        self.state, self.last_busy = EngineState.STARTING, now

    def started(self, now: float) -> None:
        self.state, self.last_busy = EngineState.AWAKE, now

    def woke(self, now: float) -> None:
        self.state, self.last_busy = EngineState.AWAKE, now

    def slept(self) -> None:
        self.state = EngineState.ASLEEP

    def stopped(self) -> None:
        self.state = EngineState.STOPPED

    def failed(self) -> None:
        self.state = EngineState.STOPPED
