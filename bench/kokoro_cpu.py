"""
Side measurement: Kokoro TTS on CPU vs the GPU baseline.

Synthesizes the English output of two bench chapters (from the
``hf_bf16_prod`` results) with Kokoro on CPU, using production's text prep
and utterance splitting, and reports the real-time factor and CPU usage.
Audio is discarded; nothing is written to the data dir.

Usage (from the repo root):
    python -m bench.kokoro_cpu [--chapters KEY KEY] [--source hf_bf16_prod]
"""

from __future__ import annotations

import argparse
import json
import os
import threading
import time

import numpy as np
import psutil

from bench.common import RESULTS_DIR

DEFAULT_CHAPTERS = ["34b448b7_1690", "b1b1d396_1018"]


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--chapters", nargs="+", default=DEFAULT_CHAPTERS)
    ap.add_argument("--source", default="hf_bf16_prod")
    a = ap.parse_args()

    os.environ["CUDA_VISIBLE_DEVICES"] = ""  # make sure nothing lands on the GPU
    from kokoro import KPipeline
    from app.config import settings
    from app.pipeline.tts import SAMPLE_RATE, prepare_for_tts, split_into_utterances

    src = json.loads((RESULTS_DIR / f"{a.source}.json").read_text(encoding="utf-8"))
    cfg = settings.tts
    t0 = time.perf_counter()
    pipe = KPipeline(lang_code=cfg.lang_code, device="cpu")
    load_s = time.perf_counter() - t0

    proc = psutil.Process()
    results = {"load_s": round(load_s, 1), "cpu_count_logical": psutil.cpu_count(),
               "cpu_count_physical": psutil.cpu_count(logical=False),
               "torch_threads": None, "chapters": []}
    import torch
    results["torch_threads"] = torch.get_num_threads()

    for key in a.chapters:
        english = src["chapters"][key]["english"]
        utterances = split_into_utterances(prepare_for_tts(english))
        samples: list[float] = []
        stop = threading.Event()

        def sample_cpu():
            psutil.cpu_percent(None)
            while not stop.wait(1.0):
                samples.append(psutil.cpu_percent(None))

        th = threading.Thread(target=sample_cpu, daemon=True)
        th.start()
        cpu_t0 = proc.cpu_times()
        start = time.perf_counter()
        n_samples = 0
        for u in utterances:
            for r in pipe(u, voice=cfg.voice, speed=cfg.speed, split_pattern=r"\n+"):
                if r.audio is not None:
                    n_samples += len(r.audio)
        elapsed = time.perf_counter() - start
        cpu_t1 = proc.cpu_times()
        stop.set()
        th.join()
        audio_s = n_samples / SAMPLE_RATE
        proc_cpu = (cpu_t1.user - cpu_t0.user) + (cpu_t1.system - cpu_t0.system)
        row = {
            "chapter": key,
            "utterances": len(utterances),
            "en_chars": len(english),
            "audio_s": round(audio_s, 1),
            "synth_s": round(elapsed, 1),
            "rtf": round(audio_s / elapsed, 2),
            "system_cpu_pct_mean": round(float(np.mean(samples)), 1) if samples else None,
            "process_cores_busy": round(proc_cpu / elapsed, 1),
        }
        results["chapters"].append(row)
        print(row, flush=True)

    out = RESULTS_DIR / "kokoro_cpu.json"
    out.write_text(json.dumps(results, indent=2), encoding="utf-8")
    print(f"wrote {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
