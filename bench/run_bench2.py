"""
Benchmark run 2: vLLM with production's repetition penalty, with and without a
sampling-time CJK/pinyin token block. Writes bench/results/run2/<config>.json.

Usage (from the repo root):
    python -m bench.token_block                         # once: build the blocked-id list
    python -m bench.run_bench2 --config vllm_awq_pen
    python -m bench.run_bench2 --sleep-test             # optional: vLLM sleep/wake timings
    python -m bench.run_bench2 --list

Each config: idle VRAM -> load (timed) -> untimed warm-up -> (block configs)
untimed sanity test -> single-stream pass over every chunk x 3 seeds (the
quality dataset; also concurrency 1) -> (servers) batched passes at
concurrency 8 and 32 over the same 39 requests -> shut down.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import platform
import sys
from pathlib import Path
import time
from datetime import datetime, timezone

import httpx

from app.utils.metrics import GpuSampler, set_phase
from bench.common import (
    COMMON_SAMPLING, MODEL_ID, RESULTS_DIR, assemble_chapter, load_prepared, messages_for,
    quality_metrics,
)
from bench.engines import HFEngine, VllmServer, chat_stream, windows_to_wsl
from bench.run_bench import gpu_env, nvml_used_mb, summarize_requests, wait_vram_settle, window
from bench.token_block import BLOCK_FILE

RUN2_DIR = RESULTS_DIR / "run2"
SEEDS = (1234, 2345, 3456)
CONCURRENCY_LEVELS = (8, 32)
REPO_WSL = windows_to_wsl(Path(__file__).resolve().parents[1])

PEN = {"repetition_penalty": 1.15, "no_repeat_ngram_size": None}
PROD = {"repetition_penalty": 1.15, "no_repeat_ngram_size": 6}
AWQ = "Qwen/Qwen2.5-7B-Instruct-AWQ"

CONFIGS = {
    "hf_bf16_prod":       {"engine": "hf", "weights": "bf16", "params": PROD, "block": False},
    "vllm_bf16_pen":      {"engine": "vllm", "weights": "bf16", "params": PEN, "block": False,
                           "model": MODEL_ID, "args": []},
    "vllm_fp8_pen":       {"engine": "vllm", "weights": "FP8 on-the-fly", "params": PEN, "block": False,
                           "model": MODEL_ID, "args": ["--quantization", "fp8"]},
    "vllm_awq_pen":       {"engine": "vllm", "weights": "AWQ int4", "params": PEN, "block": False,
                           "model": AWQ, "args": []},
    "vllm_fp8_pen_block": {"engine": "vllm", "weights": "FP8 on-the-fly", "params": PEN, "block": True,
                           "model": MODEL_ID, "args": ["--quantization", "fp8"]},
    "vllm_awq_pen_block": {"engine": "vllm", "weights": "AWQ int4", "params": PEN, "block": True,
                           "model": AWQ, "args": []},
}

BLOCK_ENV = {
    "PYTHONPATH": f"{REPO_WSL}/bench/vllm_plugins",
    "CJK_BLOCK_FILE": f"{REPO_WSL}/bench/results/blocked_tokens.json",
}
BLOCK_ARGS = ["--logits-processors", "cjk_block:CJKBlockProcessor"]

SANITY_COPY_SRC = (
    "夜色渐深，城中灯火一盏盏亮起。林凡独自站在城墙上，望着远处连绵的群山，心中思绪万千。"
    "他想起三年前离开家乡时，母亲站在村口送别的身影，不由得握紧了手中的长剑。"
)
SANITY_PROMPTS = {
    "copy_invite": [
        {"role": "system", "content": "You are a helpful assistant."},
        {"role": "user", "content": "Repeat this Chinese text exactly, character for character, "
                                    "with no translation and no other words:\n\n" + SANITY_COPY_SRC},
    ],
    "normal_translation": None,  # filled with the production prompt below
}


def server_extra(server: VllmServer, params: dict, block: bool) -> dict:
    extra = server.extra_body(params)
    if block:
        extra["vllm_xargs"] = {"cjk_block": 1}
    return extra


def jobs_for(prepared) -> list[tuple]:
    return [(ch["key"], i, text, seed)
            for seed in SEEDS for ch in prepared for i, text in enumerate(ch["chunks"])]


async def server_pass(server, prepared, params, block, concurrency, count_tokens):
    jobs = jobs_for(prepared)
    sem = asyncio.Semaphore(concurrency)
    extra = server_extra(server, params, block)
    limits = httpx.Limits(max_connections=concurrency + 4, max_keepalive_connections=concurrency + 4)
    async with httpx.AsyncClient(base_url=server.base_url, limits=limits) as client:
        async def one(job):
            key, idx, text, seed = job
            async with sem:
                r = await chat_stream(client, messages_for(text), COMMON_SAMPLING, extra, seed, count_tokens)
            r.update(chapter=key, chunk_index=idx, seed=seed)
            if concurrency == 1:
                print(f"  s{seed} {key}#{idx}: {r['output_tokens']} tok in {r['total_s']:.1f}s "
                      f"({r['decode_tok_s']} tok/s, {r['finish_reason']})", flush=True)
            return r
        start = time.perf_counter()
        reqs = await asyncio.gather(*(one(j) for j in jobs))
        return list(reqs), time.perf_counter() - start


def hf_pass(engine: HFEngine, prepared, params):
    reqs = []
    start = time.perf_counter()
    for key, idx, text, seed in jobs_for(prepared):
        r = engine.generate(messages_for(text), COMMON_SAMPLING, params, seed)
        r.update(chapter=key, chunk_index=idx, seed=seed)
        reqs.append(r)
        print(f"  s{seed} {key}#{idx}: {r['output_tokens']} tok in {r['total_s']:.1f}s "
              f"({r['decode_tok_s']} tok/s, {r['finish_reason']})", flush=True)
    return reqs, time.perf_counter() - start


def chapters_by_seed(prepared, reqs) -> dict:
    """{seed: {chapter: {"english", "chunks": [...], "quality"}}}."""
    out: dict[str, dict] = {}
    for seed in SEEDS:
        sel = {(r["chapter"], r["chunk_index"]): r for r in reqs if r["seed"] == seed}
        per = {}
        for ch in prepared:
            parts = [sel[(ch["key"], i)] for i in range(len(ch["chunks"])) if (ch["key"], i) in sel]
            texts = [p["text"] for p in parts]
            english = assemble_chapter(texts, ch["mode"]) if texts else ""
            hit = any(p["finish_reason"] == "length" for p in parts)
            per[ch["key"]] = {"english": english, "chunks": texts,
                              "chunk_finish": [p["finish_reason"] for p in parts],
                              "quality": quality_metrics(english, ch["zh_chars"], hit)}
        out[str(seed)] = per
    return out


async def sanity_test(server: VllmServer, params, count_tokens, prepared) -> dict:
    prompts = dict(SANITY_PROMPTS)
    prompts["normal_translation"] = messages_for(prepared[0]["chunks"][0][:600])
    sampling = {**COMMON_SAMPLING, "max_new_tokens": 400}
    out = {}
    async with httpx.AsyncClient(base_url=server.base_url) as c:
        for name, msgs in prompts.items():
            for block in (False, True):
                r = await chat_stream(c, msgs, sampling, server_extra(server, params, block), 1234, count_tokens)
                cjk = sum(1 for ch in r["text"] if 0x3000 <= ord(ch) <= 0x9FFF or 0xFF00 <= ord(ch) <= 0xFFEF
                          or 0xF900 <= ord(ch) <= 0xFAFF)
                out[f"{name}__block_{'on' if block else 'off'}"] = {
                    "prompt": msgs[-1]["content"], "output": r["text"], "cjk_chars": cjk,
                    "output_tokens": r["output_tokens"]}
                print(f"  sanity {name} block={'on' if block else 'off'}: {cjk} CJK, "
                      f"{r['output_tokens']} tok: {r['text'][:80]!r}", flush=True)
    return out


def run(config_id: str) -> dict:
    cfg = CONFIGS[config_id]
    params = cfg["params"]
    prepared = load_prepared()
    RUN2_DIR.mkdir(parents=True, exist_ok=True)
    (RUN2_DIR / "logs").mkdir(exist_ok=True)
    log_path = RUN2_DIR / "logs" / f"{config_id}.log"
    if cfg["block"] and not BLOCK_FILE.exists():
        raise SystemExit("run `python -m bench.token_block` first")

    from transformers import AutoTokenizer
    tok = AutoTokenizer.from_pretrained(MODEL_ID)
    count_tokens = lambda s: len(tok(s)["input_ids"])  # noqa: E731

    sampler = GpuSampler(interval=1.0)
    sampler.start()
    idle_mb = nvml_used_mb()
    result = {
        "config": config_id, **{k: v for k, v in cfg.items() if k != "args"}, "args": cfg.get("args"),
        "sampling": COMMON_SAMPLING, "seeds": list(SEEDS),
        "started": datetime.now(timezone.utc).isoformat(),
        "env": {**gpu_env(), "os": platform.platform(), "python": sys.version.split()[0]},
        "idle_vram_mb": round(idle_mb),
    }
    print(f"[{config_id}] idle VRAM {idle_mb:.0f} MB", flush=True)

    set_phase("load")
    t0 = time.perf_counter()
    engine = server = None
    try:
        if cfg["engine"] == "hf":
            engine = HFEngine(MODEL_ID)
            mem = engine.load()
        else:
            args = cfg["args"] + (BLOCK_ARGS if cfg["block"] else [])
            server = VllmServer(cfg["model"], log_path, extra_args=args,
                                env=BLOCK_ENV if cfg["block"] else None)
            server.start()
            server.wait_ready()
            mem = {}
        load_s = time.perf_counter() - t0
        time.sleep(2)
        after = nvml_used_mb()
        if server:
            mem = server.memory_breakdown()
        result["load"] = {"load_s": round(load_s, 1), "vram_after_load_mb": round(after - idle_mb), **mem}
        result["engine_version"] = engine.version() if engine else server.version()
        print(f"[{config_id}] loaded in {load_s:.1f}s, +{after - idle_mb:.0f} MB ({result['engine_version']})",
              flush=True)

        # Untimed warm-up
        warm = {**COMMON_SAMPLING, "max_new_tokens": 128}
        first = prepared[0]["chunks"][0]
        if engine:
            engine.generate(messages_for(first), warm, params, SEEDS[0])
        else:
            async def _warm():
                async with httpx.AsyncClient(base_url=server.base_url) as c:
                    await chat_stream(c, messages_for(first), warm, server_extra(server, params, cfg["block"]),
                                      SEEDS[0], count_tokens)
            asyncio.run(_warm())
            if cfg["block"]:
                result["sanity"] = asyncio.run(sanity_test(server, params, count_tokens, prepared))
        sampler.take_window()

        set_phase("single")
        print(f"[{config_id}] single-stream pass, {len(SEEDS)} seeds", flush=True)
        if engine:
            reqs, wall = hf_pass(engine, prepared, params)
        else:
            reqs, wall = asyncio.run(server_pass(server, prepared, params, cfg["block"], 1, count_tokens))
        set_phase("idle")
        result["single"] = {**summarize_requests(reqs, wall), "gpu": window(sampler, "single"),
                            "per_request": [{k: v for k, v in r.items() if k != "text"} for r in reqs]}
        result["by_seed"] = chapters_by_seed(prepared, reqs)
        s = result["single"]
        print(f"[{config_id}] single: {s['aggregate_tok_s']} tok/s, {s['wall_s']}s", flush=True)

        result["batched"] = {}
        if server:
            for c in CONCURRENCY_LEVELS:
                phase = f"c{c}"
                set_phase(phase)
                breqs, bwall = asyncio.run(server_pass(server, prepared, params, cfg["block"], c, count_tokens))
                set_phase("idle")
                result["batched"][str(c)] = {**summarize_requests(breqs, bwall), "gpu": window(sampler, phase),
                                             "outputs": [{"chapter": r["chapter"], "chunk_index": r["chunk_index"],
                                                          "seed": r["seed"], "text": r["text"],
                                                          "finish_reason": r["finish_reason"]} for r in breqs]}
                b = result["batched"][str(c)]
                print(f"[{config_id}] c={c}: {b['aggregate_tok_s']} tok/s over {b['requests']} req "
                      f"in {b['wall_s']}s", flush=True)
        peak = max([result["single"]["gpu"].get("vram_used_mb_max", 0)]
                   + [b["gpu"].get("vram_used_mb_max", 0) for b in result["batched"].values()])
        result["peak_vram_mb"] = round(peak - idle_mb) if peak else None
    finally:
        set_phase("idle")
        if engine:
            engine.close()
        if server:
            server.stop()

    if server:
        settled = wait_vram_settle(idle_mb)
        result["vram_after_shutdown_mb"] = round(settled - idle_mb)
        print(f"[{config_id}] after shutdown: {settled - idle_mb:+.0f} MB vs idle", flush=True)
    result["finished"] = datetime.now(timezone.utc).isoformat()
    out = RUN2_DIR / f"{config_id}.json"
    out.write_text(json.dumps(result, ensure_ascii=False, indent=1), encoding="utf-8")
    print(f"[{config_id}] wrote {out}", flush=True)
    return result


# ---------------------------------------------------------------------------
# Optional: sleep mode (for a future "gaming mode" pause)
# ---------------------------------------------------------------------------

def sleep_test(cycles: int = 2) -> dict:
    prepared = load_prepared()
    RUN2_DIR.mkdir(parents=True, exist_ok=True)
    (RUN2_DIR / "logs").mkdir(exist_ok=True)
    from transformers import AutoTokenizer
    tok = AutoTokenizer.from_pretrained(MODEL_ID)
    count_tokens = lambda s: len(tok(s)["input_ids"])  # noqa: E731
    idle_mb = nvml_used_mb()
    server = VllmServer(AWQ, RUN2_DIR / "logs" / "sleep_test.log", extra_args=["--enable-sleep-mode"],
                        env={"VLLM_SERVER_DEV_MODE": "1"})
    probe = messages_for(prepared[0]["chunks"][0])
    sampling = {**COMMON_SAMPLING, "max_new_tokens": 512}
    params = PEN
    result = {"config": "vllm_awq_pen + --enable-sleep-mode", "idle_vram_mb": round(idle_mb), "cycles": []}

    def req() -> dict:
        async def go():
            async with httpx.AsyncClient(base_url=server.base_url) as c:
                return await chat_stream(c, probe, sampling, server.extra_body(params), 1234, count_tokens)
        r = asyncio.run(go())
        return {k: r[k] for k in ("output_tokens", "ttft_s", "total_s", "decode_tok_s")}

    try:
        t0 = time.perf_counter()
        server.start()
        server.wait_ready()
        result["load_s"] = round(time.perf_counter() - t0, 1)
        result["engine_version"] = server.version()
        time.sleep(2)
        result["awake_vram_mb"] = round(nvml_used_mb() - idle_mb)
        req()  # warm-up
        result["reference_request"] = req()
        print(f"[sleep] awake +{result['awake_vram_mb']} MB, reference {result['reference_request']}", flush=True)
        for i in range(cycles):
            cyc: dict = {}
            t = time.perf_counter()
            r = httpx.post(server.base_url + "/sleep", params={"level": 1}, timeout=600)
            cyc["sleep_http"] = r.status_code
            cyc["sleep_s"] = round(time.perf_counter() - t, 2)
            time.sleep(3)
            cyc["asleep_vram_mb"] = round(nvml_used_mb() - idle_mb)
            cyc["is_sleeping"] = httpx.get(server.base_url + "/is_sleeping", timeout=10).json()
            t = time.perf_counter()
            r = httpx.post(server.base_url + "/wake_up", timeout=600)
            cyc["wake_http"] = r.status_code
            cyc["wake_s"] = round(time.perf_counter() - t, 2)
            time.sleep(1)
            cyc["awake_vram_mb"] = round(nvml_used_mb() - idle_mb)
            cyc["first_request_after_wake"] = req()
            cyc["second_request_after_wake"] = req()
            result["cycles"].append(cyc)
            print(f"[sleep] cycle {i + 1}: {cyc}", flush=True)
    finally:
        server.stop()
    result["vram_after_shutdown_mb"] = round(wait_vram_settle(idle_mb) - idle_mb)
    (RUN2_DIR / "sleep_test.json").write_text(json.dumps(result, indent=1), encoding="utf-8")
    print(f"[sleep] wrote {RUN2_DIR / 'sleep_test.json'}", flush=True)
    return result


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", choices=sorted(CONFIGS))
    ap.add_argument("--sleep-test", action="store_true")
    ap.add_argument("--list", action="store_true")
    a = ap.parse_args()
    if a.sleep_test:
        sleep_test()
        return 0
    if a.list or not a.config:
        for k, v in CONFIGS.items():
            print(f"{k:20s} {v['engine']:5s} {v['weights']:15s} rep {v['params']['repetition_penalty']}"
                  f"{' + ngram 6' if v['params'].get('no_repeat_ngram_size') else ''}"
                  f"{'  [CJK block]' if v['block'] else ''}")
        return 0
    run(a.config)
    return 0


if __name__ == "__main__":
    sys.exit(main())
