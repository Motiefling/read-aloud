"""The worker: three loops in threads.

- **translate**: long-polls for translate leases (up to ``translate_lease_limit`` sections),
  makes sure vLLM is awake, translates them concurrently, sends results.
- **render** (``render_loops`` of them, each with its own TTS engine instance so they really run
  side by side): long-polls for one render lease at a time, renders it, sends the result.
- **control** (every ``gaming.poll_s``): reads device VRAM, feeds gaming mode, reports to the
  server and picks up the manual gaming setting, heartbeats active leases, lets the engine
  lifecycle sleep or stop vLLM, unloads Kokoro while paused.

Gaming mode pause = no new leases; work already leased finishes; then vLLM sleeps and Kokoro
unloads (decision F). Narration on CPU while paused is ``gaming.cpu_narration_while_paused``.
"""

from __future__ import annotations

import functools
import logging
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Callable

from ...contracts.v1 import WorkerCapabilities, WorkerStatus
from ...core.ports.tts import TTSEngine
from ...core.validation import ValidationConfig
from ...core.worker.lifecycle import EngineState
from .engine_manager import EngineManager
from .jobs import render_job, titles_job, translate_job
from .source_http import HttpWorkSource

log = logging.getLogger(__name__)
GAMING = {"auto": None, "on": True, "off": False}


class Worker:
    def __init__(self, *, source: HttpWorkSource, engines: EngineManager, engine, tts: TTSEngine, data_dir: Path,
                 vcfg: ValidationConfig, normalize: Callable[[str], str] | None, read_vram: Callable[[], float | None],
                 lease_limit: int = 8, long_poll_s: int = 30, heartbeat_s: int = 30, poll_s: float = 10,
                 sentence_gap_s: float = 0.15, block_gap_s: float = 0.7, cpu_tts: TTSEngine | None = None,
                 pools: tuple[str, ...] = ("translate", "render"), extra_tts: tuple[TTSEngine, ...] = (),
                 clock: Callable[[], float] = time.monotonic, sleep: Callable[[float], None] = time.sleep) -> None:
        """``extra_tts``: one more TTS engine per additional render loop (``tts`` drives the first).
        ``clock``/``sleep``: injectable, so tests can drive one step at a time on a fake clock."""
        self.clock, self.sleep = clock, sleep
        self.source, self.engines, self.engine, self.tts = source, engines, engine, tts
        self.render_engines: tuple[TTSEngine, ...] = (tts, *extra_tts)
        self.data_dir, self.vcfg, self.normalize, self.read_vram = data_dir, vcfg, normalize, read_vram
        self.lease_limit, self.long_poll_s, self.heartbeat_s, self.poll_s = lease_limit, long_poll_s, heartbeat_s, poll_s
        self.sentence_gap_s, self.block_gap_s, self.cpu_tts, self.pools = sentence_gap_s, block_gap_s, cpu_tts, pools
        self.gaming = engines.gaming
        self.active: dict[str, str] = {}           # lease id -> pool
        self.lock = threading.Lock()
        self.stop = threading.Event()
        self.last_beat = 0.0
        self.stats = {"translated": 0, "rendered": 0, "titles": 0, "failures": 0}
        self.status_log: list[dict] = []

    # ---------------- helpers ----------------
    def _track(self, leases, pool):
        with self.lock:
            for l in leases:
                self.active[l.lease_id] = pool

    def _done(self, lease_id):
        with self.lock:
            self.active.pop(lease_id, None)

    def _busy(self, pool: str) -> bool:
        with self.lock:
            return any(p == pool for p in self.active.values())

    def _submit(self, lease, result, kind):
        ack = self.source.submit(result)
        self._done(lease.lease_id)
        key = "failures" if result.type == "failure" else kind
        self.stats[key] += 1
        log.info("%s %s -> %s (%s)", kind, lease.section_id, result.type, ack.reason or "ok")

    # ---------------- loops ----------------
    def translate_once(self) -> str:
        """One step of the translate loop: 'paused', 'idle', 'unavailable' or 'worked'."""
        if self.gaming.paused:
            return "paused"
        caps = WorkerCapabilities(engine_id=self.engine.id, supports_batching=True,
                                  supports_token_block=self.engine.capabilities.supports_token_block, supports_titles=True,
                                  supports_glossary=True)
        leases = self.source.lease("translate", self.lease_limit, self.long_poll_s, caps)
        if not leases:
            return "idle"
        self._track(leases, "translate")
        if not self.engines.ensure_awake():
            from ...contracts.v1 import StageFailure
            for l in leases:
                self._submit(l, StageFailure(lease_id=l.lease_id, kind="retryable", message="vLLM not available"),
                             "translated")
            return "unavailable"
        with ThreadPoolExecutor(max_workers=len(leases)) as pool:
            results = list(pool.map(self._translate_one, leases))
        for l, r in zip(leases, results):
            self._submit(l, r, "titles" if l.input.type == "titles" else "translated")
        return "worked"

    def _translate_one(self, lease):
        if lease.input.type == "titles":
            return titles_job(lease, self.engine, self.normalize)
        return translate_job(lease, self.engine, self.vcfg, self.normalize)

    def translate_loop(self):
        while not self.stop.is_set():
            step = self.translate_once()
            if step == "paused":
                self.sleep(1)
            elif step == "unavailable":
                self.sleep(10)

    def render_once(self, index: int = 0) -> str:
        """One step of render loop ``index``: 'paused', 'idle' or 'worked'."""
        gpu_tts = self.render_engines[index]
        paused = self.gaming.paused
        # while paused only the first loop narrates on CPU (if enabled); the others idle
        cpu = self.cpu_tts if index == 0 else None
        engine = cpu if (paused and cpu) else (None if paused else gpu_tts)
        if engine is None:
            return "paused"
        leases = self.source.lease("render", 1, self.long_poll_s, WorkerCapabilities(
            tts_engine=gpu_tts.id, voice_features=sorted(engine.capabilities.voice_features)))
        for l in leases:
            self._track([l], "render")
            self._submit(l, render_job(l, engine, self.data_dir, sentence_gap_s=self.sentence_gap_s,
                                       block_gap_s=self.block_gap_s), "rendered")
        return "worked" if leases else "idle"

    def render_loop(self, index: int = 0):
        while not self.stop.is_set():
            if self.render_once(index) == "paused":
                self.sleep(1)

    def _tts_loaded(self) -> bool:
        return any(getattr(e, "loaded", False) for e in self.render_engines)

    def control_tick(self):
        now = self.clock()
        device = self.read_vram()
        acct = self.engines.account
        if device is not None:
            self.gaming.observe(now, acct.others(device))
        try:
            state = self.source.report(WorkerStatus(
                worker_id=self.source.worker_id, paused=self.gaming.paused, reason=self.gaming.reason,
                others_vram_mb=acct.others(device) if device is not None else None, device_vram_mb=device,
                own_vram_mb=round(acct.own_mb), engine_state=self.engines.lc.state.value,
                tts_loaded=self._tts_loaded(), active_leases=len(self.active)))
            self.gaming.set_manual(GAMING[state.gaming])
        except Exception as e:
            log.warning("control report failed: %s", e)
        with self.lock:
            ids = list(self.active)
        if ids and now - self.last_beat >= self.heartbeat_s:
            try:
                self.source.heartbeat(ids)
            except Exception as e:
                log.warning("heartbeat failed: %s", e)
            self.last_beat = now
        self.engines.tick(busy=self._busy("translate"))
        if self.gaming.paused and self._tts_loaded() and not self._busy("render"):
            before = self.read_vram()
            for e in self.render_engines:
                if getattr(e, "loaded", False):
                    e.unload()
            self.sleep(2)
            after = self.read_vram()
            if before is not None and after is not None:
                acct.measure_transition(before, after)
        if self.engines.lc.state is EngineState.STOPPED and not self._tts_loaded() \
                and device is not None and not self.active:
            acct.nothing_loaded(device)
        self.status_log.append({"t": round(now, 1), "device": device, "others": acct.others(device) if device else None,
                                "own": round(acct.own_mb), "paused": self.gaming.paused, "reason": self.gaming.reason,
                                "engine": self.engines.lc.state.value, "tts_loaded": self._tts_loaded(),
                                "active": len(self.active)})

    def control_loop(self):
        while not self.stop.is_set():
            try:
                self.control_tick()
            except Exception:
                log.exception("control tick failed")
            self.stop.wait(self.poll_s)

    baseline_override_mb: float | None = None

    def prepare(self) -> None:
        """Take the VRAM baseline (desktop use with nothing of ours loaded), once."""
        device = self.read_vram()
        if device is not None and not self.engines.account.started:
            self.engines.account.start(device, self.baseline_override_mb)

    def run(self) -> list[threading.Thread]:
        self.prepare()
        loops = [(self.control_loop, "control_loop")]
        for p in self.pools:
            if p == "render":
                loops += [(functools.partial(self.render_loop, i), f"render_loop_{i}")
                          for i in range(len(self.render_engines))]
            else:
                loops.append((getattr(self, f"{p}_loop"), f"{p}_loop"))
        threads = [threading.Thread(target=self._guard(f, name), name=name, daemon=True) for f, name in loops]
        for t in threads:
            t.start()
        self.threads = threads
        return threads

    def _guard(self, fn, name):
        def run():
            while not self.stop.is_set():
                try:
                    fn()
                except Exception:
                    log.exception("%s crashed; restarting in 10 s", name)
                    self.stop.wait(10)
        return run

    def shutdown(self, join_s: float = 60, hurry: threading.Event | None = None):
        """Stop leasing, let in-flight work finish (up to ``join_s``, or until ``hurry`` is set), then
        unload everything. Loops that are only long-polling for work aren't waited for."""
        hurry = hurry or threading.Event()
        self.stop.set()
        self.engines.close()
        deadline = time.monotonic() + join_s
        while self.active and time.monotonic() < deadline and not hurry.wait(0.2):   # short: see stopping.py
            pass
        if self.active:
            log.warning("stopping with %d chapters unfinished; the server hands them out again when their "
                        "leases expire", len(self.active))
        grace = min(deadline, time.monotonic() + 2)
        for t in getattr(self, "threads", []):
            t.join(max(0.0, grace - time.monotonic()))
        self.engines.shutdown()
        for e in self.render_engines:
            if not getattr(e, "loaded", True):
                continue                            # unloading would import PyTorch for nothing
            try:
                e.unload()
            except Exception:
                pass
