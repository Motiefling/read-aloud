"""Narration with 1, 2 and 3 render loops on the same 20 dev chapters (phase 2b, P3).

    python -m bench.rehearsal.render_loops [--loops 1,2,3]

Starts from the dress rehearsal's copy (``dev-data/work/dress``: 20 chapters already translated
and validated). For each loop count it copies that DB and the chapter text into
``dev-data/work/render_loops/n<N>/`` (gitignored), sets the 20 render jobs back to pending, and
runs the new server plus a render-only worker (no vLLM) with ``worker.render_loops = N`` until
all 20 are done. nvidia-smi is sampled every second (device VRAM, GPU busy %). Writes
``bench/results/phase2b/render_loops.json``; stops everything it started.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sqlite3
import statistics
import subprocess
import sys
import threading
import time
from pathlib import Path

import httpx

from bench.engines import HF_CACHE_WSL
from bench.rehearsal.setup import CONFIG

ROOT = Path(__file__).resolve().parents[2]
SRC = ROOT / "dev-data" / "work" / "dress"
WORK = ROOT / "dev-data" / "work" / "render_loops"
OUT = ROOT / "bench" / "results" / "phase2b" / "render_loops.json"
PORT = 8803


def smi() -> tuple[float, float]:
    r = subprocess.run(["nvidia-smi", "--query-gpu=memory.used,utilization.gpu", "--format=csv,noheader,nounits"],
                       capture_output=True, text=True)
    mem, util = r.stdout.strip().split(",")
    return float(mem), float(util)


def render_sections(db: Path) -> list[str]:
    con = sqlite3.connect(db)
    ids = [r[0] for r in con.execute("SELECT DISTINCT section_id FROM jobs WHERE stage = 'render' AND state = 'done' "
                                     "AND updated_at >= '2026-12-11' ORDER BY section_id")]
    con.close()
    return ids


def setup(n: int, procs: int = 1, cpu_threads: int = 0) -> tuple[list[Path], Path, list[str]]:
    """``procs`` > 1: that many worker processes with one loop each (one config per process)."""
    d = WORK / ((f"n{n}" if procs == 1 else f"p{procs}") + f"_t{cpu_threads}")
    if d.exists():
        shutil.rmtree(d)
    data = d / "data"
    data.mkdir(parents=True)
    for sub in ("novels", "sections"):
        shutil.copytree(SRC / "data" / sub, data / sub)
    db = data / "audiobooks.db"
    shutil.copy(SRC / "data" / "audiobooks.db", db)
    from readaloud.adapters.persistence.sqlite.migrator import migrate
    migrate(db, now="2026-12-12 00:00:00", options={"skip_orphan_recovery": True, "skip_url_backfill": True})
    ids = render_sections(db)
    con = sqlite3.connect(db)
    with con:
        q = ",".join("?" * len(ids))
        con.execute("UPDATE jobs SET state = 'cancelled' WHERE state IN ('pending', 'leased')")
        con.execute(f"UPDATE jobs SET state = 'pending', attempts = 0, lease_id = NULL, leased_by = NULL, "
                    f"lease_expires_at = NULL, last_error = NULL WHERE stage = 'render' AND section_id IN ({q})", ids)
        con.execute("UPDATE acquire_requests SET state = 'done', remaining = 0")
    con.close()
    (d / "logs").mkdir()
    cfg = d / "config.yaml"
    text = CONFIG.format(data=data.as_posix(), db=db.as_posix(), port=PORT, hf=HF_CACHE_WSL,
                         blocked=(ROOT / "bench/results/blocked_tokens.json").as_posix(), logs=(d / "logs").as_posix(),
                         sleep_s=300, stop_s=1800, resume_s=60)
    # tts.cpu_threads: 0 = PyTorch's default (what the first runs used, before the setting existed)
    text = text.replace("  pause_between_paragraphs_ms: 700\n",
                        f"  pause_between_paragraphs_ms: 700\n  cpu_threads: {cpu_threads}\n")
    if procs == 1:
        text = text.replace("  translate_lease_limit: 10\n", f"  translate_lease_limit: 10\n  render_loops: {n}\n")
        cfg.write_text(text, encoding="utf-8")
        return [cfg], db, ids
    cfgs = []
    for i in range(procs):
        c = d / f"config_{i}.yaml"
        c.write_text(text.replace("  translate_lease_limit: 10\n", "  translate_lease_limit: 10\n  render_loops: 1\n")
                     .replace("worker_id: rehearsal-worker", f"worker_id: rehearsal-worker-{i}"), encoding="utf-8")
        cfgs.append(c)
    return cfgs, db, ids


def done_count(db: Path, ids: list[str]) -> tuple[int, int]:
    con = sqlite3.connect(f"file:{db.as_posix()}?mode=ro", uri=True, timeout=10)
    q = ",".join("?" * len(ids))
    rows = dict(con.execute(f"SELECT state, COUNT(*) FROM jobs WHERE stage = 'render' AND section_id IN ({q}) "
                            "AND state != 'cancelled' GROUP BY state", ids).fetchall())
    con.close()
    return rows.get("done", 0), rows.get("failed", 0)


def audio_seconds(db: Path, ids: list[str]) -> float:
    con = sqlite3.connect(f"file:{db.as_posix()}?mode=ro", uri=True)
    cols = [r[1] for r in con.execute("PRAGMA table_info(renders)")]
    col = "duration_s" if "duration_s" in cols else None
    total = 0.0
    if col:
        q = ",".join("?" * len(ids))
        total = con.execute(f"SELECT SUM(d) FROM (SELECT MAX({col}) AS d FROM renders WHERE section_id IN ({q}) "
                            "GROUP BY section_id)", ids).fetchone()[0] or 0.0
    con.close()
    return round(total, 1)


def run(n: int, procs: int = 1, cpu_threads: int = 0) -> dict:
    cfgs, db, ids = setup(n, procs, cpu_threads)
    cfg = cfgs[0]
    logs = cfg.parent / "logs"
    env = {**os.environ, "READ_ALOUD_CONFIG": str(cfg), "PYTHONIOENCODING": "utf-8"}
    idle_mem, _ = smi()
    samples: list[tuple[float, float, float]] = []
    stop = threading.Event()

    def sampler():
        while not stop.is_set():
            m, u = smi()
            samples.append((time.time(), m, u))
            stop.wait(1)

    srv = subprocess.Popen([sys.executable, "-m", "readaloud.apps.server", "--config", str(cfg), "--port", str(PORT)],
                           cwd=ROOT, env=env, stdout=open(logs / "server.log", "w"), stderr=subprocess.STDOUT)
    wrk = None
    res: dict = {"loops": n if procs == 1 else procs, "mode": "threads" if procs == 1 else "processes",
                 "cpu_threads": cpu_threads, "chapters": len(ids), "idle_vram_mb": idle_mem}
    try:
        for _ in range(60):
            try:
                if httpx.get(f"http://127.0.0.1:{PORT}/api/queue", timeout=5).status_code == 200:
                    break
            except httpx.HTTPError:
                time.sleep(1)
        threading.Thread(target=sampler, daemon=True).start()
        t0 = time.time()
        wrk = [subprocess.Popen([sys.executable, "-m", "readaloud.apps.worker", "--config", str(c), "--pools", "render"],
                                cwd=ROOT, env={**env, "READ_ALOUD_CONFIG": str(c)},
                                stdout=open(logs / f"worker_{i}.log", "w"), stderr=subprocess.STDOUT)
               for i, c in enumerate(cfgs)]
        first = None
        progress = []
        while time.time() - t0 < 40 * 60:
            done, failed = done_count(db, ids)
            if done and first is None:
                first = round(time.time() - t0, 1)
            if not progress or progress[-1][1] != done:
                progress.append((round(time.time() - t0, 1), done))
                print(f"loops={res['loops']} {res['mode']} t={progress[-1][0]}s done={done} failed={failed}", flush=True)
            if done + failed >= len(ids):
                break
            time.sleep(2)
        total = time.time() - t0
        stop.set()
        busy = [s for s in samples if s[0] >= t0]
        res.update(done=done, failed=failed, total_s=round(total, 1), first_done_s=first,
                   chapters_per_min=round(done / total * 60, 2), progress=progress,
                   peak_vram_mb=max(m for _, m, _ in busy), vram_over_idle_mb=round(max(m for _, m, _ in busy) - idle_mem),
                   gpu_busy_mean_pct=round(statistics.mean(u for _, _, u in busy), 1),
                   gpu_busy_samples=[u for _, _, u in busy], audio_s=audio_seconds(db, ids))
        res["realtime_x"] = round(res["audio_s"] / total, 1) if res["audio_s"] else None
    finally:
        stop.set()
        for w in wrk or []:
            w.terminate()
        for w in wrk or []:
            try:
                w.wait(120)
            except subprocess.TimeoutExpired:
                w.kill()
        srv.terminate()
        srv.wait(60)
        time.sleep(5)
        res["vram_after_mb"] = smi()[0]
    return res


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--loops", default="1,2,3")
    ap.add_argument("--repeat", type=int, default=1)
    ap.add_argument("--procs", action="store_true", help="N worker processes with one loop each, not N threads")
    ap.add_argument("--cpu-threads", type=int, default=0, help="tts.cpu_threads (0 = PyTorch default)")
    a = ap.parse_args(argv)
    OUT.parent.mkdir(parents=True, exist_ok=True)
    results = json.loads(OUT.read_text(encoding="utf-8")) if OUT.exists() else []
    for rep in range(a.repeat):
        for n in (int(x) for x in a.loops.split(",")):
            r = run(1, n, a.cpu_threads) if a.procs else run(n, 1, a.cpu_threads)
            r["repeat"] = rep
            print(json.dumps({k: v for k, v in r.items() if k not in ("gpu_busy_samples", "progress")}), flush=True)
            results.append(r)
            OUT.write_text(json.dumps(results, indent=1), encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
