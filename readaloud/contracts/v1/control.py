"""Worker control (gaming mode, decision F): the worker reports its state and learns the manual
gaming setting; the command on Port's PC and (later) the PWA change that setting."""

from __future__ import annotations

from typing import Literal

from .common import Message

GamingSetting = Literal["auto", "on", "off"]


class WorkerStatus(Message):
    worker_id: str
    paused: bool = False
    reason: str = ""
    others_vram_mb: float | None = None
    device_vram_mb: float | None = None
    own_vram_mb: float | None = None
    engine_state: str = ""            # translation engine: stopped / starting / awake / asleep
    tts_loaded: bool = False
    active_leases: int = 0


class ControlState(Message):
    gaming: GamingSetting = "auto"
    workers: list[WorkerStatus] = []


class SetGaming(Message):
    gaming: GamingSetting
