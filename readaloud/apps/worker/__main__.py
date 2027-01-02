"""python -m readaloud.apps.worker [--config FILE] [--pools translate,render]"""

from __future__ import annotations

import argparse
import logging
from pathlib import Path

from ...adapters.gpu.nvidia_smi import device_used_mb
from ...adapters.translation.vllm import VllmEngine, VllmServer
from ...adapters.translation.vllm.server import VllmLaunch
from ...adapters.tts.kokoro import KokoroEngine
from ...adapters.voice_effects import WorkbenchEffects
from ...base.config import load_settings
from ...base.config.loader import resolve_path
from ...core.validation import ValidationConfig
from ...core.worker.gaming import GamingMode, VramAccount
from ...core.worker.lifecycle import EngineLifecycle
from .engine_manager import EngineManager
from .performer import Performer
from .source_http import HttpWorkSource
from .stopping import StopRequest, on_window_close
from .worker import Worker


def build(settings, pools: tuple[str, ...]) -> Worker:
    w, vs, prof = settings.worker, settings.worker.vllm, settings.active_model()
    if prof is None and "translate" in pools:
        raise SystemExit("translate_stage.model_profile names no profile in translation_models")
    launch = VllmLaunch(model_id=prof.model_id if prof else "", quantization=None, wsl_distro=vs.wsl_distro, venv=vs.venv,
                        hf_cache=vs.hf_cache, port=vs.port, gpu_memory_utilization=vs.gpu_memory_utilization,
                        max_model_len=vs.max_model_len, token_block_file=vs.token_block_file)
    server = VllmServer(launch, resolve_path(vs.log_path))
    gaming = GamingMode(threshold_mb=w.gaming.others_vram_threshold_mb, resume_after_s=w.gaming.resume_after_below_s,
                        auto=w.gaming.auto)
    engines = EngineManager(server, EngineLifecycle(vs.sleep_after_idle_s, vs.stop_after_idle_s), VramAccount(), gaming,
                            read_vram=device_used_mb, start_timeout_s=vs.start_timeout_s)
    engine = VllmEngine(server.base_url, max_concurrency=vs.max_concurrency, token_block_loaded=server.token_block_loaded)
    t = settings.tts
    normalize = None
    if settings.translate_stage.convert_traditional:
        from opencc import OpenCC
        normalize = OpenCC("t2s").convert
    effects = WorkbenchEffects()
    tts = [Performer(KokoroEngine(lang_code=t.lang_code, device=t.device, sample_rate=t.sample_rate, cpu_threads=t.cpu_threads), effects)
           for _ in range(max(1, w.render_loops))]
    worker = Worker(source=HttpWorkSource(settings.internal_api.base_url, w.worker_id,
                                          token=settings.internal_api.token), engines=engines, engine=engine,
                  tts=tts[0], extra_tts=tuple(tts[1:]),
                  cpu_tts=Performer(KokoroEngine(lang_code=t.lang_code, device="cpu"), effects) if w.gaming.cpu_narration_while_paused else None,
                  data_dir=settings.data_dir(), vcfg=ValidationConfig(**settings.validation.model_dump()),
                  normalize=normalize, read_vram=device_used_mb, lease_limit=w.translate_lease_limit,
                  long_poll_s=w.long_poll_s, heartbeat_s=w.heartbeat_s, poll_s=w.gaming.poll_s,
                  block_gap_s=t.pause_between_paragraphs_ms / 1000, pools=pools)
    worker.baseline_override_mb = w.gaming.baseline_vram_mb
    return worker


log = logging.getLogger(__name__)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="python -m readaloud.apps.worker")
    ap.add_argument("--config", type=Path)
    ap.add_argument("--pools", default="translate,render")
    a = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    worker = build(load_settings(a.config), tuple(p for p in a.pools.split(",") if p))
    stop = StopRequest()
    stop.install()

    def window_closed():
        worker.stop.set()           # lease nothing more: without vLLM, each chapter would lose an attempt
        worker.engines.server.stop_detached()
    on_window_close(window_closed)
    worker.run()
    log.info("worker running; press Ctrl+C to stop")
    stop.wait()
    log.info("stopping: finishing the chapters in progress (up to a minute). Press Ctrl+C again to stop now")
    worker.shutdown(hurry=stop.hurry)
    log.info("worker stopped")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
