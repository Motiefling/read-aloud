"""Where narration's CPU time goes: Kokoro on CUDA, one chapter's sentences, with PyTorch's CPU
thread count set to 16 (default here), 4 and 1. Measures wall time, process CPU time and the
seconds of audio made. One process per setting (torch's thread pool is fixed once used).

    python -m bench.rehearsal.kokoro_threads [--sentences 60]

Reads sentences from a section JSON of the dress rehearsal copy (dev-data, gitignored); writes
only ``bench/results/phase2b/kokoro_threads.json`` (numbers, no text).
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "bench" / "results" / "phase2b" / "kokoro_threads.json"


def sentences(n: int) -> list[str]:
    from readaloud.core.stages.speech_prep import prepare
    docs = sorted((ROOT / "dev-data" / "work" / "dress" / "data" / "sections").rglob("*.json"))
    out: list[str] = []
    for p in docs:
        d = json.loads(p.read_text(encoding="utf-8"))
        blocks = [(b["id"], b["text"]) for b in (d.get("translation") or {}).get("blocks", [])]
        out += [s.text for s in prepare(blocks, [])[1]]
        if len(out) >= n:
            break
    return out[:n]


def child(threads: int, n: int) -> dict:
    import torch
    if threads:
        torch.set_num_threads(threads)
    from readaloud.adapters.tts.kokoro import KokoroEngine
    from readaloud.base.models import VoicePreset
    eng = KokoroEngine(device="cuda")
    preset = VoicePreset.single("af_bella", "kokoro", legacy=True)
    texts = sentences(n)
    eng.synthesize(texts[0], preset)                   # load + warm up
    t0, c0 = time.perf_counter(), time.process_time()
    audio = 0.0
    for t in texts:
        a = eng.synthesize(t, preset)
        audio += a.samples.size / a.sample_rate
    wall, cpu = time.perf_counter() - t0, time.process_time() - c0
    return {"threads": torch.get_num_threads(), "sentences": len(texts), "wall_s": round(wall, 2),
            "cpu_s": round(cpu, 2), "cores_busy": round(cpu / wall, 2), "audio_s": round(audio, 1),
            "realtime_x": round(audio / wall, 1)}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--sentences", type=int, default=60)
    ap.add_argument("--child", type=int)
    a = ap.parse_args(argv)
    if a.child is not None:
        print(json.dumps(child(a.child, a.sentences)))
        return 0
    rows = []
    for threads in (0, 4, 1):
        r = subprocess.run([sys.executable, "-m", "bench.rehearsal.kokoro_threads", "--child", str(threads),
                            "--sentences", str(a.sentences)], cwd=ROOT, capture_output=True, text=True,
                           env={**os.environ, "PYTHONIOENCODING": "utf-8"})
        line = [l for l in r.stdout.splitlines() if l.startswith("{")]
        if not line:
            print(r.stderr[-2000:])
            return 1
        rows.append(json.loads(line[-1]))
        print(rows[-1], flush=True)
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(rows, indent=1), encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
