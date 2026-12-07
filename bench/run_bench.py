"""
Run one benchmark configuration and write bench/results/<config>.json.

Usage (from the repo root):
    python -m bench.run_bench --config hf_bf16_prod
    python -m bench.run_bench --list

Each run: record idle VRAM -> load model/start server (timed) -> single-stream
pass over all chunks -> (servers) batched passes at concurrency 8 and 32 ->
shut down -> confirm VRAM returned to the idle level.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import platform
import sys
import time
from datetime import datetime, timezone

import httpx

from app.utils.metrics import GpuSampler, set_phase
from bench.common import (
    BATCH_REPLICAS, COMMON_SAMPLING, MODEL_ID, PARAM_SETS, RESULTS_DIR, SEED,
    assemble_chapter, iter_requests, load_prepared, messages_for, quality_metrics,
)
from bench.engines import HFEngine, LlamaCppServer, VllmServer, chat_stream, gguf_path

CONFIGS = {
    "hf_bf16_prod":  {"engine": "hf", "weights": "bf16", "params": "prod"},
    "hf_bf16_clean": {"engine": "hf", "weights": "bf16", "params": "clean"},
    "vllm_bf16":     {"engine": "vllm", "weights": "bf16", "params": "clean",
                      "model": MODEL_ID, "args": []},
    "vllm_fp8":      {"engine": "vllm", "weights": "bf16 -> FP8 (on-the-fly, --quantization fp8)",
                      "params": "clean", "model": MODEL_ID, "args": ["--quantization", "fp8"]},
    "vllm_awq":      {"engine": "vllm", "weights": "AWQ int4 (Qwen/Qwen2.5-7B-Instruct-AWQ)",
                      "params": "clean", "model": "Qwen/Qwen2.5-7B-Instruct-AWQ", "args": []},
    "llamacpp_q6":   {"engine": "llamacpp", "weights": "GGUF Q6_K (Qwen/Qwen2.5-7B-Instruct-GGUF)",
                      "params": "clean", "quant": "q6_k"},
    "llamacpp_q4":   {"engine": "llamacpp", "weights": "GGUF Q4_K_M (Qwen/Qwen2.5-7B-Instruct-GGUF)",
                      "params": "clean", "quant": "q4_k_m"},
}
CONCURRENCY_LEVELS = (8, 32)


# ---------------------------------------------------------------------------
# GPU helpers
# ---------------------------------------------------------------------------

def nvml_used_mb() -> float:
    import pynvml
    pynvml.nvmlInit()
    h = pynvml.nvmlDeviceGetHandleByIndex(0)
    return pynvml.nvmlDeviceGetMemoryInfo(h).used / 2**20


def gpu_env() -> dict:
    import pynvml
    pynvml.nvmlInit()
    h = pynvml.nvmlDeviceGetHandleByIndex(0)
    cuda = pynvml.nvmlSystemGetCudaDriverVersion()
    return {
        "gpu": pynvml.nvmlDeviceGetName(h),
        "driver": pynvml.nvmlSystemGetDriverVersion(),
        "cuda_driver": f"{cuda // 1000}.{(cuda % 1000) // 10}",
        "vram_total_mb": round(pynvml.nvmlDeviceGetMemoryInfo(h).total / 2**20),
    }


def wait_vram_settle(target_mb: float, tolerance_mb: float = 1024, timeout: float = 90) -> float:
    deadline = time.time() + timeout
    used = nvml_used_mb()
    while time.time() < deadline:
        used = nvml_used_mb()
        if used <= target_mb + tolerance_mb:
            break
        time.sleep(2)
    return used


def window(sampler: GpuSampler, phase: str) -> dict:
    stats = sampler.take_window().get(phase, {})
    return {k: v for k, v in stats.items() if not k.startswith("mem_ctrl")} | (
        {"mem_ctrl_pct_mean": stats.get("mem_ctrl_pct_mean")} if stats else {})


# ---------------------------------------------------------------------------
# Passes
# ---------------------------------------------------------------------------

def summarize_requests(reqs: list[dict], wall_s: float) -> dict:
    out_tokens = sum(r["output_tokens"] for r in reqs)
    ttfts = [r["ttft_s"] for r in reqs if r["ttft_s"] is not None]
    decs = [r["decode_tok_s"] for r in reqs if r["decode_tok_s"]]
    return {
        "requests": len(reqs),
        "wall_s": round(wall_s, 2),
        "output_tokens": out_tokens,
        "aggregate_tok_s": round(out_tokens / wall_s, 2) if wall_s else None,
        "mean_ttft_s": round(sum(ttfts) / len(ttfts), 3) if ttfts else None,
        "mean_decode_tok_s": round(sum(decs) / len(decs), 2) if decs else None,
        "hit_max": sum(1 for r in reqs if r["finish_reason"] == "length"),
    }


def single_stream_hf(engine: HFEngine, prepared, params) -> tuple[list[dict], float]:
    reqs = []
    start = time.perf_counter()
    for key, idx, text in iter_requests(prepared):
        r = engine.generate(messages_for(text), COMMON_SAMPLING, params, SEED)
        r.update(chapter=key, chunk_index=idx)
        reqs.append(r)
        print(f"  {key}#{idx}: {r['output_tokens']} tok in {r['total_s']:.1f}s "
              f"({r['decode_tok_s']} tok/s, ttft {r['ttft_s']}s, {r['finish_reason']})", flush=True)
    return reqs, time.perf_counter() - start


async def run_server_pass(server, prepared, params, concurrency: int, replicas: int,
                          count_tokens) -> tuple[list[dict], float]:
    jobs = []
    for rep in range(replicas):
        for key, idx, text in iter_requests(prepared):
            jobs.append((key, idx, text, SEED + rep))
    sem = asyncio.Semaphore(concurrency)
    extra = server.extra_body(params)
    limits = httpx.Limits(max_connections=concurrency + 4, max_keepalive_connections=concurrency + 4)
    async with httpx.AsyncClient(base_url=server.base_url, limits=limits) as client:
        async def one(job):
            key, idx, text, seed = job
            async with sem:
                r = await chat_stream(client, messages_for(text), COMMON_SAMPLING, extra, seed, count_tokens)
            r.update(chapter=key, chunk_index=idx, seed=seed)
            if concurrency == 1:
                print(f"  {key}#{idx}: {r['output_tokens']} tok in {r['total_s']:.1f}s "
                      f"({r['decode_tok_s']} tok/s, ttft {r['ttft_s']}s, {r['finish_reason']})", flush=True)
            return r
        start = time.perf_counter()
        reqs = await asyncio.gather(*(one(j) for j in jobs))
        return list(reqs), time.perf_counter() - start


def chapter_outputs(prepared, reqs) -> dict:
    by_key: dict[str, dict[int, dict]] = {}
    for r in reqs:
        by_key.setdefault(r["chapter"], {})[r["chunk_index"]] = r
    out = {}
    for ch in prepared:
        parts = by_key.get(ch["key"], {})
        texts = [parts[i]["text"] for i in sorted(parts)]
        english = assemble_chapter(texts, ch["mode"]) if texts else ""
        hit = any(p["finish_reason"] == "length" for p in parts.values())
        out[ch["key"]] = {"english": english,
                          "quality": quality_metrics(english, ch["zh_chars"], hit)}
    return out


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def run(config_id: str) -> dict:
    cfg = CONFIGS[config_id]
    params = PARAM_SETS[cfg["params"]]
    prepared = load_prepared()
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    (RESULTS_DIR / "logs").mkdir(exist_ok=True)
    log_path = RESULTS_DIR / "logs" / f"{config_id}.log"

    sampler = GpuSampler(interval=1.0)
    sampler.start()
    idle_mb = nvml_used_mb()
    result = {
        "config": config_id, **cfg, "param_values": params, "sampling": COMMON_SAMPLING,
        "seed": SEED, "started": datetime.now(timezone.utc).isoformat(),
        "env": {**gpu_env(), "os": platform.platform(), "python": sys.version.split()[0]},
        "idle_vram_mb": round(idle_mb),
    }
    print(f"[{config_id}] idle VRAM {idle_mb:.0f} MB", flush=True)

    set_phase("load")
    t0 = time.perf_counter()
    engine = server = None
    try:
        _load(cfg, log_path, result, idle_mb, t0, sampler, config_id)
    except BaseException:
        if result.get("_server"):
            result["_server"].stop()
        raise
    engine, server = result.pop("_engine"), result.pop("_server")
    _passes(cfg, config_id, params, prepared, result, engine, server, sampler, idle_mb)

    if cfg["engine"] == "hf":
        result["vram_after_shutdown_mb"] = "n/a (in-process; freed when this process exits)"
    else:
        settled = wait_vram_settle(idle_mb)
        result["vram_after_shutdown_mb"] = round(settled - idle_mb)
        print(f"[{config_id}] after shutdown: {settled - idle_mb:+.0f} MB vs idle", flush=True)

    result["finished"] = datetime.now(timezone.utc).isoformat()
    out = RESULTS_DIR / f"{config_id}.json"
    out.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"[{config_id}] wrote {out}", flush=True)
    return result


def _load(cfg, log_path, result, idle_mb, t0, sampler, config_id):
    result["_engine"] = result["_server"] = None
    if cfg["engine"] == "hf":
        engine = HFEngine(MODEL_ID)
        result["_engine"] = engine
        mem = engine.load()
        server = None
    else:
        if cfg["engine"] == "llamacpp":
            server = LlamaCppServer(gguf_path(cfg["quant"]), log_path)
        else:
            server = VllmServer(cfg["model"], log_path, extra_args=cfg["args"])
        result["_server"] = server
        server.start()
        server.wait_ready()
        mem = {}
        engine = None
    load_s = time.perf_counter() - t0
    time.sleep(2)
    after_load = nvml_used_mb()
    if server:
        mem = server.memory_breakdown()
    result["load"] = {"load_s": round(load_s, 1), "vram_after_load_mb": round(after_load - idle_mb), **mem}
    result["engine_version"] = engine.version() if engine else server.version()
    sampler.take_window()
    print(f"[{config_id}] loaded in {load_s:.1f}s, +{after_load - idle_mb:.0f} MB VRAM "
          f"({result['engine_version']})", flush=True)


def _passes(cfg, config_id, params, prepared, result, engine, server, sampler, idle_mb):
    try:
        from transformers import AutoTokenizer
        tok = AutoTokenizer.from_pretrained(MODEL_ID)
        count_tokens = lambda s: len(tok(s)["input_ids"])  # noqa: E731

        # Untimed warm-up (CUDA graphs, allocator, kernels) on a short output
        warm_sampling = {**COMMON_SAMPLING, "max_new_tokens": 128}
        first = prepared[0]["chunks"][0]
        if engine:
            engine.generate(messages_for(first), warm_sampling, params, SEED)
        else:
            async def _warm():
                async with httpx.AsyncClient(base_url=server.base_url) as c:
                    await chat_stream(c, messages_for(first), warm_sampling,
                                      server.extra_body(params), SEED, count_tokens)
            asyncio.run(_warm())
        sampler.take_window()

        # Single stream (doubles as concurrency 1)
        set_phase("single")
        print(f"[{config_id}] single-stream pass", flush=True)
        if engine:
            reqs, wall = single_stream_hf(engine, prepared, params)
        else:
            reqs, wall = asyncio.run(run_server_pass(server, prepared, params, 1, 1, count_tokens))
        set_phase("idle")
        result["single"] = {**summarize_requests(reqs, wall), "gpu": window(sampler, "single"),
                            "per_request": [{k: v for k, v in r.items() if k != "text"} for r in reqs]}
        result["chapters"] = chapter_outputs(prepared, reqs)
        s = result["single"]
        print(f"[{config_id}] single: {s['aggregate_tok_s']} tok/s aggregate, "
              f"{s['mean_decode_tok_s']} decode, {s['wall_s']}s", flush=True)

        # Batched (servers only)
        result["batched"] = {}
        if server:
            for c in CONCURRENCY_LEVELS:
                phase = f"c{c}"
                set_phase(phase)
                breqs, bwall = asyncio.run(
                    run_server_pass(server, prepared, params, c, BATCH_REPLICAS, count_tokens))
                set_phase("idle")
                result["batched"][str(c)] = {**summarize_requests(breqs, bwall),
                                             "gpu": window(sampler, phase)}
                b = result["batched"][str(c)]
                print(f"[{config_id}] c={c}: {b['aggregate_tok_s']} tok/s aggregate over "
                      f"{b['requests']} requests in {b['wall_s']}s", flush=True)
        peak = max([result["single"]["gpu"].get("vram_used_mb_max", 0)]
                   + [b["gpu"].get("vram_used_mb_max", 0) for b in result["batched"].values()])
        result["peak_vram_mb"] = round(peak - idle_mb) if peak else None
    finally:
        set_phase("idle")
        if engine:
            engine.close()
            del engine
        if server:
            server.stop()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", choices=sorted(CONFIGS))
    ap.add_argument("--list", action="store_true")
    a = ap.parse_args()
    if a.list or not a.config:
        for k, v in CONFIGS.items():
            print(f"{k:15s} {v['engine']:9s} {v['weights']}  [{v['params']}]")
        return 0
    run(a.config)
    return 0


if __name__ == "__main__":
    sys.exit(main())
