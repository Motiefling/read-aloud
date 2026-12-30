"""Carries out the engine lifecycle (decision E) on the real vLLM server, and keeps the VRAM
account gaming mode needs: every start / wake / sleep / stop is measured as a change in device
use, and our own readings are ignored while one is in progress (``GamingMode.settle``)."""

from __future__ import annotations

import logging
import threading
import time
from typing import Callable

from ...adapters.translation.vllm import VllmServer
from ...core.worker.gaming import GamingMode, VramAccount
from ...core.worker.lifecycle import EngineLifecycle, EngineState

log = logging.getLogger(__name__)


class EngineManager:
    def __init__(self, server: VllmServer, lifecycle: EngineLifecycle, account: VramAccount, gaming: GamingMode, *,
                 read_vram: Callable[[], float | None], start_timeout_s: float = 900,
                 clock: Callable[[], float] = time.monotonic, sleep: Callable[[float], None] = time.sleep) -> None:
        """``clock`` and ``sleep`` are injectable so tests run on a fake clock without real waits."""
        self.server, self.lc, self.account, self.gaming = server, lifecycle, account, gaming
        self.read_vram, self.start_timeout_s, self.clock, self.sleep = read_vram, start_timeout_s, clock, sleep
        self.lock = threading.RLock()
        self.closing = threading.Event()
        self.events: list[dict] = []          # transitions with timings, for logs and tests

    def _measured(self, name: str, action: Callable[[], None], settle_s: float, after_wait_s: float = 3.0) -> None:
        self.gaming.settle(self.clock() + settle_s)
        before = self.read_vram()
        t0 = time.perf_counter()
        action()
        took = time.perf_counter() - t0
        self.sleep(after_wait_s)
        after = self.read_vram()
        if before is not None and after is not None:
            self.account.measure_transition(before, after)
        self.gaming.settle(self.clock() + 5)
        ev = {"event": name, "seconds": round(took, 1), "vram_before": before, "vram_after": after,
              "own_mb": round(self.account.own_mb)}
        self.events.append(ev)
        log.info("vLLM %s in %.1f s (device %s -> %s MB, ours now %.0f MB)", name, took, before, after, self.account.own_mb)

    def ensure_awake(self) -> bool:
        """Start or wake the engine if work is waiting and we're not paused."""
        with self.lock:
            if self.closing.is_set():
                return False
            action = self.lc.decide(self.clock(), want=True, busy=False, paused=self.gaming.paused)
            try:
                if action == "start":
                    self.lc.starting(self.clock())
                    self._measured("start", lambda: (self.server.start(), self.server.wait_ready(self.start_timeout_s)),
                                   settle_s=self.start_timeout_s, after_wait_s=5)
                    self.lc.started(self.clock())
                elif action == "wake":
                    self._measured("wake", self.server.wake, settle_s=60)
                    self.lc.woke(self.clock())
            except Exception:
                if self.closing.is_set():
                    log.info("vLLM %s cancelled: the worker is stopping", action)
                else:
                    log.exception("vLLM %s failed", action)
                self.server.stop()
                self.lc.failed()
            return self.lc.state is EngineState.AWAKE

    def tick(self, *, busy: bool) -> str | None:
        """Called every few seconds: sleep or stop when idle or paused."""
        with self.lock:
            action = self.lc.decide(self.clock(), want=False, busy=busy, paused=self.gaming.paused)
            try:
                if action == "sleep":
                    self._measured("sleep", self.server.sleep, settle_s=60)
                    self.lc.slept()
                elif action == "stop":
                    self._measured("stop", self.server.stop, settle_s=120, after_wait_s=5)
                    self.lc.stopped()
            except Exception:
                log.exception("vLLM %s failed; stopping it", action)
                self.server.stop()
                self.lc.failed()
            return action

    def close(self) -> None:
        """The worker is stopping: start nothing new, and give up on a start in progress. An engine
        that is awake keeps running, so work in progress can finish."""
        self.closing.set()
        self.server.cancel_start()

    def shutdown(self) -> None:
        self.close()
        with self.lock:
            if self.lc.state is not EngineState.STOPPED:
                self.server.stop()
                self.lc.stopped()
