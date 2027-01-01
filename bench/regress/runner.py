"""Run one regression config and save its raw output.

Writes ``bench/results/regress/<name>/raw.json`` (model outputs) and ``meta.json``
(config, seeds, timing, what else was on the GPU). Raw outputs contain novel text,
so they stay under the gitignored ``bench/results/``.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

from bench.regress.configs import CONFIGS

REPO = Path(__file__).resolve().parents[2]
CHAPTERS = REPO / "bench" / "chapters"
REGRESS_DIR = REPO / "bench" / "results" / "regress"
DEV_CONFIG = REPO / "config.dev.yaml"
TRANSLATOR_RUN = Path(__file__).with_name("translator_run.py")


def gpu_snapshot() -> dict:
    """Total VRAM in use and the processes holding it (by name only)."""
    def q(args):
        r = subprocess.run(["nvidia-smi", *args, "--format=csv,noheader,nounits"],
                           capture_output=True, text=True, timeout=30)
        return [line.strip() for line in r.stdout.splitlines() if line.strip()]
    used, total = (int(x) for x in q(["--query-gpu=memory.used,memory.total"])[0].split(", "))
    apps = []
    for line in q(["--query-compute-apps=process_name,used_memory"]):
        name, mem = line.rsplit(", ", 1)
        apps.append({"process": Path(name).name, "mb": mem})
    return {"used_mb": used, "total_mb": total, "compute_apps": apps,
            "at": datetime.now(timezone.utc).isoformat()}


def _translator_once(source: str, out: Path, seeds: list[int], label: str, log: Path) -> int:
    worktree = None
    cwd = REPO
    try:
        if source != "current":
            worktree = Path(tempfile.mkdtemp(prefix=f"regress-{label}-"))
            worktree.rmdir()
            subprocess.run(["git", "worktree", "add", "--detach", str(worktree), source],
                           cwd=REPO, check=True, capture_output=True)
            cwd = worktree
        env = {**os.environ, "READ_ALOUD_CONFIG": str(DEV_CONFIG), "PYTHONIOENCODING": "utf-8"}
        cmd = [sys.executable, str(TRANSLATOR_RUN), "--chapters", str(CHAPTERS), "--out", str(out),
               "--label", label, "--seeds", *map(str, seeds)]
        with open(log, "a", encoding="utf-8") as fh:
            fh.write(f"\n=== {datetime.now().isoformat()} cwd={cwd}\n")
            fh.flush()
            return subprocess.run(cmd, cwd=cwd, env=env, stdout=fh, stderr=subprocess.STDOUT).returncode
    finally:
        if worktree is not None:
            subprocess.run(["git", "worktree", "remove", "--force", str(worktree)],
                           cwd=REPO, capture_output=True)
            shutil.rmtree(worktree, ignore_errors=True)
            subprocess.run(["git", "worktree", "prune"], cwd=REPO, capture_output=True)


def _run_translator(cfg: dict, out_dir: Path, seeds: list[int], name: str) -> dict:
    log = out_dir / "run.log"
    raw = out_dir / "raw.json"
    attempts = 0
    while True:
        attempts += 1
        code = _translator_once(cfg["source"], raw, seeds, name, log)
        if code == 0:
            return {"attempts": attempts, "status": "ok"}
        oom = "out of memory" in log.read_text(encoding="utf-8", errors="replace").lower()
        if oom and attempts == 1:
            print(f"[{name}] out of memory; retrying once", flush=True)
            time.sleep(30)
            continue
        return {"attempts": attempts, "status": "oom" if oom else f"failed (exit {code})"}


def _run_chunks(cfg: dict, out_dir: Path, seeds: list[int], name: str) -> dict:
    import bench.run_bench2 as rb2

    rb2.RUN2_DIR = out_dir
    rb2.SEEDS = tuple(seeds)
    rb2.CONCURRENCY_LEVELS = ()  # quality only; tonight's speed numbers aren't comparable anyway
    attempts = 0
    while True:
        attempts += 1
        try:
            rb2.run(cfg["run2_config"])
            (out_dir / f"{cfg['run2_config']}.json").replace(out_dir / "raw.json")
            return {"attempts": attempts, "status": "ok"}
        except Exception as e:  # vLLM start failures surface as timeouts/HTTP errors
            log = out_dir / "logs" / f"{cfg['run2_config']}.log"
            text = log.read_text(encoding="utf-8", errors="replace").lower() if log.exists() else ""
            oom = "out of memory" in text or "outofmemory" in text
            print(f"[{name}] failed: {e!r} (oom={oom})", flush=True)
            if oom and attempts == 1:
                time.sleep(30)
                continue
            return {"attempts": attempts, "status": ("oom" if oom else "failed") + f": {e!r}"[:300]}


def run(config_id: str, seeds: list[int], name: str | None = None) -> Path:
    cfg = CONFIGS[config_id]
    name = name or config_id
    out_dir = REGRESS_DIR / name
    out_dir.mkdir(parents=True, exist_ok=True)
    meta = {"name": name, "config": config_id, **cfg, "seeds": seeds,
            "started": datetime.now(timezone.utc).isoformat(), "gpu_before": gpu_snapshot()}
    print(f"[{name}] start; GPU {meta['gpu_before']['used_mb']} MB in use", flush=True)
    t0 = time.perf_counter()
    if cfg["kind"] == "translator":
        meta["outcome"] = _run_translator(cfg, out_dir, seeds, name)
    elif cfg["kind"] == "pipeline":
        from bench.regress.pipeline_run import run as run_pipeline
        try:
            res = run_pipeline(CHAPTERS, out_dir / "raw.json", seeds, name, out_dir / "vllm.log",
                               glossary=cfg.get("glossary", ()))
            meta["outcome"] = {"attempts": 1, "status": "ok", "load_s": res.get("load_s"),
                               "seed_wall_s": res["seed_wall_s"], "engine_version": res.get("engine_version")}
        except Exception as e:
            meta["outcome"] = {"attempts": 1, "status": f"failed: {e!r}"[:300]}
    else:
        meta["outcome"] = _run_chunks(cfg, out_dir, seeds, name)
    meta["wall_s"] = round(time.perf_counter() - t0, 1)
    meta["finished"] = datetime.now(timezone.utc).isoformat()
    time.sleep(5)
    meta["gpu_after"] = gpu_snapshot()
    (out_dir / "meta.json").write_text(json.dumps(meta, indent=1), encoding="utf-8")
    print(f"[{name}] {meta['outcome']} in {meta['wall_s']}s; GPU after {meta['gpu_after']['used_mb']} MB",
          flush=True)
    return out_dir
