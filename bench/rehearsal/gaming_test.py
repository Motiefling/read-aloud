"""Real gaming-mode test (decision F) on the rehearsal copy made by bench.rehearsal.setup.

Starts the new server and worker (localhost), waits for real translate/render work, starts a
7 GB CUDA load (bench/rehearsal/gpu_load.py), checks the worker pauses, vLLM sleeps and Kokoro
unloads, holds, stops the load, checks it resumes and work continues. Writes timeline.json.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parents[2]
NOVEL = "e03116b8-5752-4131-9b2f-6de430c34967"


def vram() -> float:
    r = subprocess.run(["nvidia-smi", "--query-gpu=memory.used", "--format=csv,noheader,nounits"], capture_output=True, text=True)
    return float(r.stdout.strip())


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--name", default="gamingtest")
    ap.add_argument("--port", type=int, default=8801)
    ap.add_argument("--range", default="1200-1259")
    a = ap.parse_args()
    d = ROOT / "dev-data" / "work" / a.name
    cfg, logs = d / "config.yaml", d / "logs"
    base = f"http://127.0.0.1:{a.port}"
    lo, hi = (int(x) for x in a.range.split("-"))
    t0 = time.time()
    timeline: list[dict] = []

    def mark(event, **kw):
        e = {"t": round(time.time() - t0, 1), "event": event, "vram_mb": vram(), **kw}
        timeline.append(e)
        print(json.dumps(e), flush=True)
        (d / "timeline.json").write_text(json.dumps(timeline, indent=1), encoding="utf-8")

    def status():
        st = httpx.get(base + "/internal/v1/control", timeout=10).json()
        return st["workers"][0] if st["workers"] else {}

    def counts():
        rows = httpx.get(f"{base}/api/novels/{NOVEL}/chapters", timeout=30).json()
        c = {}
        for r in rows:
            if lo <= (r["chapter_number"] or 0) <= hi:
                c[r["status"]] = c.get(r["status"], 0) + 1
        return c

    def wait(pred, timeout, what):
        end = time.time() + timeout
        while time.time() < end:
            try:
                if pred():
                    return True
            except Exception:
                pass
            time.sleep(2)
        mark(f"TIMEOUT waiting for {what}")
        return False

    env = {**__import__("os").environ, "READ_ALOUD_CONFIG": str(cfg), "PYTHONIOENCODING": "utf-8"}
    srv = subprocess.Popen([sys.executable, "-m", "readaloud.apps.server", "--config", str(cfg), "--port", str(a.port)],
                           cwd=ROOT, env=env, stdout=open(logs / "server.log", "w"), stderr=subprocess.STDOUT)
    wrk = load = None
    ok = False
    try:
        wait(lambda: httpx.get(base + "/api/queue", timeout=5).status_code == 200, 120, "server")
        mark("server up", counts=counts())
        wrk = subprocess.Popen([sys.executable, "-m", "readaloud.apps.worker", "--config", str(cfg)], cwd=ROOT, env=env,
                               stdout=open(logs / "worker.log", "w"), stderr=subprocess.STDOUT)
        mark("worker started")
        wait(lambda: status().get("engine_state") == "awake", 900, "vLLM awake")
        mark("vLLM awake", status=status())
        wait(lambda: counts().get("audio_ready", 0) >= 3, 600, "first renders")
        before = counts()
        mark("working", counts=before, status=status())
        stop_file = d / "stop_load"
        stop_file.unlink(missing_ok=True)
        load = subprocess.Popen([sys.executable, str(ROOT / "bench/rehearsal/gpu_load.py"), "--gb", "7", "--seconds", "900",
                                 "--stop-file", str(stop_file)], stdout=open(logs / "gpu_load.log", "w"), stderr=subprocess.STDOUT)
        mark("gpu load started (7 GB)")
        paused = wait(lambda: status().get("paused"), 120, "pause")
        mark("paused" if paused else "not paused", status=status())
        slept = wait(lambda: status().get("engine_state") == "asleep" and not status().get("tts_loaded"), 300, "vLLM asleep")
        at_sleep = counts()
        mark("vLLM asleep + Kokoro unloaded" if slept else "not asleep", status=status(), counts=at_sleep)
        time.sleep(60)
        held = counts()
        mark("after 60 s paused", counts=held, progressed=held != at_sleep)
        stop_file.write_text("stop")
        load.wait(60)
        mark("gpu load stopped")
        resumed = wait(lambda: not status().get("paused"), 300, "resume")
        mark("resumed" if resumed else "not resumed", status=status())
        awake = wait(lambda: status().get("engine_state") == "awake", 300, "vLLM awake again")
        mark("vLLM awake again" if awake else "vLLM not awake", status=status())
        more = wait(lambda: counts().get("audio_ready", 0) > held.get("audio_ready", 0), 600, "work continues")
        mark("work continues" if more else "no progress", counts=counts())
        ok = all([paused, slept, held == at_sleep, resumed, awake, more])
    finally:
        if load and load.poll() is None:
            (d / "stop_load").write_text("stop")
            load.wait(60)
        if wrk:
            wrk.terminate()
            try:
                wrk.wait(120)
            except subprocess.TimeoutExpired:
                wrk.kill()
        subprocess.run(["wsl.exe", "-d", "Ubuntu", "--", "bash", "-lc",
                        "pkill -INT -f '[v]llm serve'; sleep 10; pkill -9 -f '[v]llm serve'; true"], capture_output=True)
        srv.terminate()
        srv.wait(60)
        time.sleep(5)
        mark("all stopped", ok=ok, final_counts=None)
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
