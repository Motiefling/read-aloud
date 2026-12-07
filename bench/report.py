"""
Build perf_engines.md and the blind review pack from bench/results/*.json.

Usage (from the repo root):
    python -m bench.report [--out perf_engines.md] [--seed 20261206]

Writes:
    perf_engines.md                 (repo root, gitignored via perf_*.md)
    blind_review/chapter_<key>.md   (outputs labelled A, B, C... per chapter)
    blind_review/_key.json          (label -> config mapping; never printed)
"""

from __future__ import annotations

import argparse
import json
import random
import string
import sys
from pathlib import Path

from bench.common import BENCH_DIR, RESULTS_DIR, load_prepared

REPO_ROOT = BENCH_DIR.parent
BLIND_DIR = REPO_ROOT / "blind_review"
ORDER = ["hf_bf16_prod", "hf_bf16_clean", "vllm_bf16", "vllm_fp8", "vllm_awq", "llamacpp_q6", "llamacpp_q4"]
SKIPPED_FILE = RESULTS_DIR / "skipped.json"


def fmt(v, d=1):
    if v is None:
        return "—"
    if isinstance(v, float):
        return f"{v:,.{d}f}"
    if isinstance(v, int):
        return f"{v:,}"
    return str(v)


def load_results() -> dict[str, dict]:
    out = {}
    for cid in ORDER:
        p = RESULTS_DIR / f"{cid}.json"
        if p.exists():
            out[cid] = json.loads(p.read_text(encoding="utf-8"))
    return out


def best_throughput(r: dict) -> tuple[str, float]:
    """(concurrency label, aggregate tok/s) at the best measured concurrency."""
    best = ("1", r["single"]["aggregate_tok_s"])
    for c, b in r.get("batched", {}).items():
        if b["aggregate_tok_s"] and b["aggregate_tok_s"] > best[1]:
            best = (c, b["aggregate_tok_s"])
    return best


def tokens_per_chapter(r: dict, n_chapters: int) -> float:
    return r["single"]["output_tokens"] / n_chapters


def build_report(results: dict, prepared: list[dict], baseline_tts_s: float | None) -> str:
    n_ch = len(prepared)
    n_chunks = sum(len(c["chunks"]) for c in prepared)
    skipped = json.loads(SKIPPED_FILE.read_text(encoding="utf-8")) if SKIPPED_FILE.exists() else {}
    any_r = next(iter(results.values()))
    env = any_r["env"]
    L: list[str] = []
    w = L.append

    w("# Inference engine and quantization benchmark: Qwen 2.5 7B Instruct\n")
    w("Translation step only (Chinese → English), on a fixed set of chapters. "
      "The production pipeline, worker, database and queue were not touched.\n")

    # ---- Environment
    w("## Environment\n")
    w(f"- **GPU:** {env['gpu']}, {fmt(env['vram_total_mb'])} MB; driver {env['driver']} "
      f"(CUDA {env['cuda_driver']}); {env['os']}")
    w("- **Engine versions:**")
    seen = set()
    for cid, r in results.items():
        if r["engine_version"] not in seen:
            seen.add(r["engine_version"])
            w(f"  - {r['engine_version']}")
    idle = [r["idle_vram_mb"] for r in results.values()]
    w(f"- **Other GPU load:** CALVIN was stopped for these runs (with permission) because it holds "
      f"~12.5 GB, which would have kept vLLM bf16 from fitting. Desktop apps remained: idle VRAM "
      f"before each config was {fmt(min(idle))}–{fmt(max(idle))} MB, with a steady ~16% GPU busy at idle. "
      "VRAM figures below are whole-device readings minus that idle level (Windows can't report "
      "per-process VRAM), so treat them as approximate.")
    w(f"- **Workload:** {n_ch} chapters, {n_chunks} prompts (production chunking, system prompt, "
      "OpenCC and pre-replacement rules imported from `app/`). Sampling for every config: "
      "temperature 0.3, top_p 0.9, top_k 20, seed 1234, max_new_tokens 4096. "
      "`prod` = repetition_penalty 1.15 + no_repeat_ngram_size 6; `clean` = repetition_penalty 1.0. "
      "No Opus-MT fallback or pinyin retry, so raw output is measured.")
    w(f"- **Batched runs** send the {n_chunks} prompts ×3 (different seeds) = {n_chunks * 3} requests, "
      "so concurrency 32 has enough work. Concurrency 1 is the single-stream pass.\n")

    # ---- Config table
    w("## Speed and resources\n")
    w("| Config | Engine | Weights | Params | Load (s) | VRAM after load (MB) | Single-stream decode tok/s | "
      "Mean TTFT (s) | Aggregate tok/s @1 | @8 | @32 | Peak VRAM (MB) | Mean GPU busy % | Mean power (W) |")
    w("|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for cid, r in results.items():
        s = r["single"]
        b = r.get("batched", {})
        busy = [s["gpu"].get("gpu_busy_pct_mean")] + [x["gpu"].get("gpu_busy_pct_mean") for x in b.values()]
        power = [s["gpu"].get("power_w_mean")] + [x["gpu"].get("power_w_mean") for x in b.values()]
        busy = [x for x in busy if x is not None]
        power = [x for x in power if x is not None]
        w(f"| `{cid}` | {r['engine']} | {r['weights']} | {r['params']} | {fmt(r['load']['load_s'])} | "
          f"{fmt(r['load']['vram_after_load_mb'])} | {fmt(s['mean_decode_tok_s'])} | {fmt(s['mean_ttft_s'], 2)} | "
          f"{fmt(s['aggregate_tok_s'])} | {fmt(b.get('8', {}).get('aggregate_tok_s'))} | "
          f"{fmt(b.get('32', {}).get('aggregate_tok_s'))} | {fmt(r.get('peak_vram_mb'))} | "
          f"{fmt(max(busy) if busy else None)} | {fmt(max(power) if power else None)} |")
    w("")
    w("GPU busy % and power are the highest per-phase mean across the single and batched passes. "
      "vLLM reserves 60% of the card up front (`--gpu-memory-utilization 0.6`), so its VRAM after load "
      "is mostly KV cache and doesn't reflect weight size. llama.cpp allocates KV cache for 32 slots × "
      "7,168 tokens. Weight and KV sizes from the engine logs:\n")
    w("| Config | Weights (MB) | KV cache (MB) |")
    w("|---|---:|---:|")
    for cid, r in results.items():
        w(f"| `{cid}` | {fmt(r['load'].get('weights_mb'))} | {fmt(r['load'].get('kv_cache_mb'))} |")
    w("")
    if any(r["engine"] == "vllm" for r in results.values()):
        w("vLLM load times include WSL start-up, Python import, `torch.compile`/CUDA-graph capture, and "
          "reading weights from the Windows drive through `/mnt/c`, which is slower than reading them natively.\n")

    # ---- Projection
    w("## Projected hours per 1,000 chapters (translation only)\n")
    w("Output tokens per chapter come from each config's own single-stream output on this set, "
      "and throughput is taken at that config's best measured concurrency. "
      "This assumes the pipeline can keep that many chapters in flight.\n")
    w("| Config | Best concurrency | Aggregate tok/s | Output tok/chapter | Hours / 1,000 ch | "
      "+ baseline TTS |")
    w("|---|---:|---:|---:|---:|---:|")
    rows = []
    for cid, r in results.items():
        c, tps = best_throughput(r)
        tpc = tokens_per_chapter(r, n_ch)
        hours = tpc * 1000 / tps / 3600 if tps else None
        with_tts = hours + baseline_tts_s * 1000 / 3600 if (hours is not None and baseline_tts_s) else None
        rows.append((cid, c, tps, tpc, hours, with_tts))
        w(f"| `{cid}` | {c} | {fmt(tps)} | {fmt(tpc, 0)} | {fmt(hours)} | {fmt(with_tts)} |")
    w("")
    if baseline_tts_s:
        w(f"\"+ baseline TTS\" adds {baseline_tts_s:.1f} s/chapter of Kokoro synthesis, MP3 conversion and "
          "reporting from `perf_baseline.md`, run serially on the GPU. Production today: about 22.4 h per 1,000 "
          "chapters end to end.\n")

    # ---- Quality
    w("## Automatic quality checks\n")
    w("Per config, over all chapters. *Pinyin flags* count chapters whose output would have "
      "triggered production's pinyin retry (>1% tone-mark density). *Non-translation* counts chapters "
      "with a preamble, refusal or translator's-note pattern. The en/zh ratio is English characters "
      "per Chinese character (production outputs usually run about 2.8–3.0).\n")
    w("| Config | Leftover CJK (total) | Pinyin flags | Hit max tokens | Empty | Non-translation | "
      "en/zh ratio (min–max) | Worst chapter |")
    w("|---|---:|---:|---:|---:|---:|---|---|")
    for cid, r in results.items():
        q = [(k, v["quality"]) for k, v in r["chapters"].items()]
        cjk = sum(x["leftover_cjk"] for _, x in q)
        pin = sum(1 for _, x in q if x["pinyin_flag"])
        hit = sum(1 for _, x in q if x["hit_max_new_tokens"])
        emp = sum(1 for _, x in q if x["empty"])
        non = sum(1 for _, x in q if x["non_translation_flags"])
        ratios = [x["en_zh_ratio"] for _, x in q if x["en_zh_ratio"] is not None]

        def badness(x):
            return (x["empty"] * 1000 + x["hit_max_new_tokens"] * 500 + x["pinyin_flag"] * 200
                    + len(x["non_translation_flags"]) * 50 + x["leftover_cjk"]
                    + abs((x["en_zh_ratio"] or 2.9) - 2.9) * 20)
        wk, wq = max(q, key=lambda kv: badness(kv[1]))
        why = []
        if wq["empty"]:
            why.append("empty")
        if wq["hit_max_new_tokens"]:
            why.append("hit max tokens")
        if wq["pinyin_flag"]:
            why.append(f"pinyin {wq['pinyin_density']:.1%}")
        if wq["non_translation_flags"]:
            why.append("/".join(wq["non_translation_flags"]))
        if wq["leftover_cjk"]:
            why.append(f"{wq['leftover_cjk']} CJK")
        why.append(f"ratio {wq['en_zh_ratio']}")
        w(f"| `{cid}` | {cjk} | {pin} | {hit} | {emp} | {non} | "
          f"{min(ratios):.2f}–{max(ratios):.2f} | {wk} ({', '.join(why)}) |")
    w("")
    w("Pinyin flags per chapter (✗ = would trigger the production retry):\n")
    keys = [c["key"] for c in prepared]
    w("| Chapter | Category | " + " | ".join(f"`{c}`" for c in results) + " |")
    w("|---|---|" + "---:|" * len(results))
    cats = {c["key"]: c["category"] for c in prepared}
    for k in keys:
        cells = []
        for r in results.values():
            q = r["chapters"][k]["quality"]
            cells.append(("✗ " if q["pinyin_flag"] else "") + f"{q['pinyin_density']:.1%}")
        w(f"| {k} | {cats[k]} | " + " | ".join(cells) + " |")
    w("")

    # ---- Hand-written interpretation for this run (local, optional)
    obs = RESULTS_DIR / "observations.md"
    if obs.exists():
        w(obs.read_text(encoding="utf-8").strip() + "\n")

    # ---- Kokoro on CPU
    kp = RESULTS_DIR / "kokoro_cpu.json"
    if kp.exists():
        k = json.loads(kp.read_text(encoding="utf-8"))
        w("## Side measurement: Kokoro TTS on CPU\n")
        w(f"Kokoro synthesized the `hf_bf16_prod` English for {len(k['chapters'])} chapters on CPU "
          f"({k['cpu_count_physical']} cores / {k['cpu_count_logical']} threads, torch using "
          f"{k['torch_threads']} threads), with production text prep and utterance splitting. "
          "Audio was discarded.\n")
        w("| Chapter | Utterances | Audio (s) | Synthesis (s) | Real-time factor | System CPU % | Cores busy (process) |")
        w("|---|---:|---:|---:|---:|---:|---:|")
        for row in k["chapters"]:
            w(f"| {row['chapter']} | {row['utterances']} | {fmt(row['audio_s'])} | {fmt(row['synth_s'])} | "
              f"{row['rtf']}x | {fmt(row['system_cpu_pct_mean'])} | {fmt(row['process_cores_busy'])} |")
        rtf = sum(r["rtf"] for r in k["chapters"]) / len(k["chapters"])
        sec = sum(r["synth_s"] for r in k["chapters"]) / len(k["chapters"])
        w("")
        w(f"On CPU, Kokoro averages **{rtf:.1f}x real time**, against **~70x on the GPU** (perf_baseline.md), "
          f"which is about {sec:.0f} s of synthesis per chapter. Moving TTS to the CPU would free the GPU, "
          "but at the batched translation speeds above (a few seconds of GPU time per chapter), CPU TTS would "
          "become the bottleneck by roughly 10×, and it occupies most of the CPU. It's only viable if "
          "translation stays slow or several CPU workers run alongside a batched GPU translator.\n")

    # ---- Skipped
    w("## Skipped configs\n")
    missing = [c for c in ORDER if c not in results]
    if not missing:
        w("- None. All configs ran.\n")
    for c in missing:
        w(f"- `{c}`: {skipped.get(c, 'not run')}")
    if missing:
        w("")

    # ---- Blind review
    w("## Blind review\n")
    w(f"The blind review pack is in `blind_review/`: one file per chapter ({n_ch} files), each with the "
      "source text and every config's output labelled A, B, C… in a different random order per chapter. "
      "The label key is in `blind_review/_key.json`. Score the outputs before opening it.\n")
    return "\n".join(L)


def write_blind_review(results: dict, prepared: list[dict], seed: int) -> None:
    rng = random.Random(seed)
    BLIND_DIR.mkdir(exist_ok=True)
    for old in BLIND_DIR.glob("chapter_*.md"):
        old.unlink()
    key: dict[str, dict[str, str]] = {}
    cids = list(results)
    for ch in prepared:
        order = cids[:]
        rng.shuffle(order)
        labels = dict(zip(string.ascii_uppercase, order))
        key[ch["key"]] = labels
        src = (BENCH_DIR / "chapters" / ch["file"]).read_text(encoding="utf-8").strip()
        out = [f"# Chapter {ch['key']}\n",
               f"{ch['zh_chars']:,} Chinese characters. Rate each translation for accuracy, fluency, "
               "name and term consistency, and anything left untranslated or added.\n",
               "## Source\n", src, ""]
        for label, cid in labels.items():
            out += [f"## Translation {label}\n", results[cid]["chapters"][ch["key"]]["english"].strip() or "_(empty)_", ""]
        (BLIND_DIR / f"chapter_{ch['key']}.md").write_text("\n".join(out), encoding="utf-8")
    (BLIND_DIR / "_key.json").write_text(json.dumps(key, indent=2), encoding="utf-8")


def baseline_tts_seconds() -> float | None:
    """Mean non-translation seconds per warm chapter from the metrics baseline run."""
    p = REPO_ROOT / "data" / "metrics" / "worker_metrics.jsonl"
    if not p.exists():
        return None
    rows = [json.loads(l) for l in p.read_text(encoding="utf-8").splitlines() if l.strip()]
    ch = [r for r in rows if r.get("record_type") == "chapter" and r.get("warm") and r.get("status") == "ok"]
    if not ch:
        return None
    vals = [r["timings_s"]["chapter_total_s"] - r["timings_s"]["qwen_s"] - r["timings_s"]["opencc_s"]
            - r["timings_s"]["title_s"] for r in ch]
    return sum(vals) / len(vals)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", type=Path, default=REPO_ROOT / "perf_engines.md")
    ap.add_argument("--seed", type=int, default=20261206)
    a = ap.parse_args()
    results = load_results()
    if not results:
        print("no results in bench/results/", file=sys.stderr)
        return 1
    prepared = load_prepared()
    a.out.write_text(build_report(results, prepared, baseline_tts_seconds()), encoding="utf-8")
    write_blind_review(results, prepared, a.seed)
    print(f"Wrote {a.out} and {BLIND_DIR} ({len(results)} configs)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
