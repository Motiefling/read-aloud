"""Run the NEW translate path (readaloud.core.stages.translate + the vLLM adapter) over the
regression chapters, the way the worker's translate pool runs it: all of a seed's chapters at
once (one thread per chapter, every chunk in flight together on vLLM).

Output: ``raw.json`` in the "translator" shape ``analyse.py`` reads (per chapter and seed: the
final English, one line per source paragraph, and every model call with its role), plus
per-seed wall time for throughput. Called by ``python -m bench.regress run --config new_path``.

Settings: the model profile and translate-stage settings come from the config
(``READ_ALOUD_CONFIG``, else ``config.yaml.example``); the vLLM paths default to the bench's
(HF cache, ``bench/results/blocked_tokens.json``).
"""

from __future__ import annotations

import json
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path

from bench.engines import HF_CACHE_WSL, VLLM_VENV, WSL_DISTRO
from readaloud.adapters.translation.vllm import VllmEngine, VllmServer
from readaloud.adapters.translation.vllm.server import VllmLaunch
from readaloud.base.config import load_settings
from readaloud.base.config.loader import PROJECT_ROOT
from readaloud.core.stages.translate import TranslateParams, translate_section
from readaloud.core.validation import ValidationConfig
from readaloud.core.validation.patterns import cjk_count

BLOCKED = PROJECT_ROOT / "bench" / "results" / "blocked_tokens.json"


def _settings():
    import os
    path = os.environ.get("READ_ALOUD_CONFIG") or str(PROJECT_ROOT / "config.yaml.example")
    return load_settings(path)


def params_from(settings, seed: int | None) -> TranslateParams:
    prof, st = settings.active_model(), settings.translate_stage
    s = prof.sampling
    return TranslateParams(template=prof.prompt_template, chunk_chars=prof.chunk_chars, temperature=s.temperature,
                           top_p=s.top_p, top_k=s.top_k, repetition_penalty=s.repetition_penalty,
                           max_tokens=s.max_new_tokens, token_block=prof.token_block.cjk,
                           retry_temperatures=tuple(st.retry_temperatures), seed=seed)


def run(chapters_dir: Path, out: Path, seeds: list[int], label: str, log_path: Path, *, glossary=()) -> dict:
    from opencc import OpenCC
    settings = _settings()
    prof, vs = settings.active_model(), settings.worker.vllm
    launch = VllmLaunch(model_id=prof.model_id, wsl_distro=vs.wsl_distro or WSL_DISTRO, venv=vs.venv or VLLM_VENV,
                        hf_cache=vs.hf_cache or HF_CACHE_WSL, port=vs.port, gpu_memory_utilization=vs.gpu_memory_utilization,
                        max_model_len=vs.max_model_len, token_block_file=vs.token_block_file or str(BLOCKED))
    server = VllmServer(launch, log_path)
    vcfg = ValidationConfig(**settings.validation.model_dump())
    cc = OpenCC("t2s")
    manifest = json.loads((chapters_dir / "manifest.json").read_text(encoding="utf-8"))
    sources = {e["key"]: (chapters_dir / e["file"]).read_text(encoding="utf-8") for e in manifest}
    result = {"label": label, "kind": "pipeline", "seeds": seeds, "profile": prof.model_dump(),
              "started": datetime.now(timezone.utc).isoformat(), "chapters": {}, "seed_wall_s": {}}
    t0 = time.perf_counter()
    server.start()
    try:
        server.wait_ready(vs.start_timeout_s)
        result["load_s"] = round(time.perf_counter() - t0, 1)
        engine = VllmEngine(server.base_url, max_concurrency=vs.max_concurrency,
                            token_block_loaded=server.token_block_loaded)
        result["engine_version"] = engine.version()
        print(f"[{label}] vLLM ready in {result['load_s']} s ({result['engine_version']})", flush=True)

        def one(key: str, seed: int) -> tuple[str, dict]:
            paras = [line for line in sources[key].splitlines() if line.strip()]
            blocks = [(f"b{i:04d}", p) for i, p in enumerate(paras, 1)]
            start = time.perf_counter()
            try:
                o = translate_section(blocks, engine, params_from(settings, seed), vcfg, normalize=cc.convert, glossary=glossary)
                english = "\n".join(t for _, t in o.blocks)
                rec = {"english": english, "error": None, "calls": o.calls, "warnings": o.warnings,
                       "final_findings": o.report.by_check(), "guesses": [asdict(g) for g in o.guesses]}
            except Exception as e:      # record and keep going
                rec = {"english": None, "error": f"{type(e).__name__}: {e}", "calls": [], "warnings": []}
            rec["seconds"] = round(time.perf_counter() - start, 1)
            rec["fallback_would_fire"] = bool(rec["english"] and cjk_count(rec["english"]))
            rec["fallback_cjk"] = cjk_count(rec["english"] or "")
            return key, rec

        for seed in seeds:
            s0 = time.perf_counter()
            with ThreadPoolExecutor(max_workers=len(sources)) as pool:
                for key, rec in pool.map(lambda k: one(k, seed), list(sources)):
                    result["chapters"].setdefault(key, {})[str(seed)] = rec
                    print(f"[{label}] {key} seed {seed}: {len(rec['calls'])} calls, {rec['seconds']} s, "
                          f"findings={rec.get('final_findings')}, error={rec['error']}", flush=True)
            result["seed_wall_s"][str(seed)] = round(time.perf_counter() - s0, 1)
            out.write_text(json.dumps(result, ensure_ascii=False, indent=1), encoding="utf-8")
    finally:
        server.stop()
    result["finished"] = datetime.now(timezone.utc).isoformat()
    out.write_text(json.dumps(result, ensure_ascii=False, indent=1), encoding="utf-8")
    return result
