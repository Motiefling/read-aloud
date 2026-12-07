"""
Summarize worker performance metrics into a Markdown report.

Reads data/metrics/worker_metrics.jsonl (written by app/utils/metrics.py)
and writes a report (default: perf_baseline.md in the repo root,
overwritten if present).

Usage:
    python scripts/summarize_metrics.py [--run-id ID] [--out PATH] [--metrics PATH]
"""

from __future__ import annotations

import argparse
import json
import statistics
import sys
from collections import defaultdict
from datetime import datetime
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_METRICS = REPO_ROOT / "data" / "metrics" / "worker_metrics.jsonl"
DEFAULT_OUT = REPO_ROOT / "perf_baseline.md"

TRANSLATION_KEYS = ("opencc_s", "qwen_s", "opus_mt_s", "title_s")
TTS_KEYS = ("tts_synth_s", "mp3_s")


def load_records(path: Path, run_id: str | None) -> list[dict]:
    records = []
    with open(path, encoding="utf-8") as f:
        for n, line in enumerate(f, 1):
            line = line.strip()
            if not line:
                continue
            try:
                rec = json.loads(line)
            except json.JSONDecodeError:
                print(f"warning: skipping malformed line {n}", file=sys.stderr)
                continue
            if run_id is None or rec.get("run_id") == run_id:
                records.append(rec)
    return records


def fmt(v, digits=1, suffix=""):
    if v is None:
        return "—"
    if isinstance(v, float):
        return f"{v:.{digits}f}{suffix}"
    return f"{v}{suffix}"


def mean(vals):
    vals = [v for v in vals if v is not None]
    return statistics.fmean(vals) if vals else None


def build_report(records: list[dict], run_id: str | None) -> str:
    loads = [r for r in records if r["record_type"] == "model_load"]
    gens = [r for r in records if r["record_type"] == "generate_call"]
    chapters_all = [r for r in records if r["record_type"] == "chapter"]
    chapters = [c for c in chapters_all if c.get("status") == "ok"]
    warm = [c for c in chapters if c.get("warm")]

    run_ids = sorted({r["run_id"] for r in records})
    load = loads[-1] if loads else None
    qwen = (load or {}).get("qwen", {})
    first_ts = min((r["ts"] for r in records), default=None)
    date = datetime.fromisoformat(first_ts).strftime("%Y-%m-%d %H:%M UTC") if first_ts else "—"

    out: list[str] = []
    w = out.append

    w("# Worker performance report\n")
    w(f"- **Run id:** {run_id or (run_ids[0] if len(run_ids) == 1 else f'all ({len(run_ids)} runs)')}")
    w(f"- **Date:** {date}")
    w(f"- **Model:** {qwen.get('model_id', '—')} ({qwen.get('dtype', '—')})")
    w(f"- **Chapters measured:** {len(chapters)} successful "
      f"({len(warm)} warm), {len(chapters_all) - len(chapters)} errored")
    w("")

    # ---- Model load
    w("## Model load\n")
    if load:
        k = load.get("kokoro", {})
        g = load.get("generation", {})
        w("| Model | Load (s) | Allocated after (MB) | Reserved after (MB) |")
        w("|---|---:|---:|---:|")
        w(f"| Qwen `{qwen.get('model_id')}` ({qwen.get('dtype')}, {qwen.get('device')}) | "
          f"{fmt(qwen.get('load_s'))} | {fmt(qwen.get('cuda_allocated_mb'), 0)} | "
          f"{fmt(qwen.get('cuda_reserved_mb'), 0)} |")
        w(f"| Kokoro (voice {k.get('voice')}, {k.get('device')}) | {fmt(k.get('load_s'))} | "
          f"{fmt(k.get('cuda_allocated_mb'), 0)} | {fmt(k.get('cuda_reserved_mb'), 0)} |")
        w("")
        w(f"Memory figures are cumulative. Generation settings: temperature "
          f"{g.get('temperature')}, max_new_tokens {g.get('max_new_tokens')}.\n")
    else:
        w("_No model_load record in this selection._\n")

    # ---- Per-chapter table
    w("## Per chapter\n")
    if chapters:
        w("| Ch | Path | Warm | zh chars | Qwen s | tok/s | TTS s | RTF | Total s | Peak VRAM (MB) |")
        w("|---:|---|:-:|---:|---:|---:|---:|---:|---:|---:|")
        for c in chapters:
            t = c["timings_s"]
            w(f"| {c['chapter_number']} | {c['path']} | {'y' if c.get('warm') else 'n'} | "
              f"{fmt(c.get('zh_chars'))} | {fmt(t.get('qwen_s'))} | {fmt(c.get('qwen_tokens_per_s'))} | "
              f"{fmt(t.get('tts_synth_s'))} | {fmt(c.get('tts_rtf'))} | {fmt(t.get('chapter_total_s'))} | "
              f"{fmt(c.get('gpu_memory', {}).get('peak_allocated_mb'), 0)} |")
        w("")
    else:
        w("_No completed chapters._\n")

    # ---- Warm averages
    w("## Averages (warm chapters only)\n")
    if warm:
        full = [c for c in warm if c["path"] == "full"]
        totals = [c["timings_s"]["chapter_total_s"] for c in warm]
        total_sum = sum(totals)
        tr = sum(sum(c["timings_s"].get(k, 0) for k in TRANSLATION_KEYS) for c in warm)
        tts = sum(sum(c["timings_s"].get(k, 0) for k in TTS_KEYS) for c in warm)
        other = total_sum - tr - tts

        w(f"- Qwen output tokens/s: **{fmt(mean(c.get('qwen_tokens_per_s') for c in full))}**")
        w(f"- Seconds per 1k zh chars (whole chapter): **{fmt(mean(c.get('s_per_1k_zh_total') for c in full))}**"
          f" (Qwen only: {fmt(mean(c.get('qwen_s_per_1k_zh') for c in full))})")
        w(f"- TTS real-time factor: **{fmt(mean(c.get('tts_rtf') for c in warm))}x**")
        w(f"- Mean chapter time: **{fmt(statistics.fmean(totals))} s**")
        w(f"- Share of chapter time: translation **{tr / total_sum:.0%}**, "
          f"TTS **{tts / total_sum:.0%}**, everything else **{other / total_sum:.0%}**")
        w("")

        phase_busy: dict[str, list] = defaultdict(list)
        phase_power: dict[str, list] = defaultdict(list)
        for c in warm:
            for ph, s in (c.get("gpu_util_by_phase") or {}).items():
                phase_busy[ph].append(s["gpu_busy_pct_mean"])
                phase_power[ph].append(s["power_w_mean"])
        if phase_busy:
            w("| Phase | Mean GPU busy % | Mean power (W) |")
            w("|---|---:|---:|")
            for ph in ("translate", "opus_mt", "tts", "mp3", "idle"):
                if ph in phase_busy:
                    w(f"| {ph} | {fmt(mean(phase_busy[ph]))} | {fmt(mean(phase_power[ph]))} |")
            w("")
        else:
            w("_No GPU utilization samples._\n")

        # ---- Projection
        hours = statistics.fmean(totals) * 1000 / 3600
        w("## Projection\n")
        w(f"At the measured warm average, **1,000 chapters ≈ {hours:.1f} hours** "
          f"({statistics.fmean(totals):.1f} s/chapter).\n")
    else:
        w("_No warm chapters, so no averages or projection._\n")

    # ---- Notes
    w("## Notes\n")
    notes = []
    retries = [g for g in gens if g.get("kind") == "pinyin_retry"]
    if retries:
        notes.append(f"{len(retries)} pinyin retr{'y' if len(retries) == 1 else 'ies'} "
                     f"(chapters {sorted({g['chapter_number'] for g in retries})}).")
    for c in chapters_all:
        n = c["chapter_number"]
        if c.get("opus_mt_triggered"):
            notes.append(f"Ch {n}: Opus-MT fallback triggered for {c.get('opus_mt_zh_chars')} "
                         f"Chinese chars ({fmt(c['timings_s'].get('opus_mt_s'))} s).")
        if c.get("tts_failed_utterances"):
            notes.append(f"Ch {n}: {c['tts_failed_utterances']} of {c.get('tts_utterances')} "
                         f"TTS utterances failed or were empty.")
        mem = c.get("gpu_memory") or {}
        peak, res = mem.get("peak_allocated_mb"), mem.get("reserved_mb")
        if peak and res and res > peak * 1.25 and res - peak > 1024:
            notes.append(f"Ch {n}: VRAM reserved {res:.0f} MB vs peak allocated {peak:.0f} MB "
                         f"({res - peak:.0f} MB held by the caching allocator).")
        if c.get("status") != "ok":
            notes.append(f"Ch {n}: chapter ended with status `{c.get('status')}`.")
    for g in gens:
        if g.get("hit_max_new_tokens"):
            notes.append(f"Ch {g.get('chapter_number')}: {g['kind']} call "
                         f"(chunk {g.get('chunk_index')}) hit max_new_tokens={g['max_new_tokens']}.")
    cold = [c for c in chapters if not c.get("warm")]
    if cold and warm:
        notes.append(f"First (cold) chapter took {cold[0]['timings_s']['chapter_total_s']:.1f} s; "
                     f"excluded from averages.")
    w("\n".join(f"- {x}" for x in notes) if notes else "- Nothing unusual recorded.")
    w("")
    return "\n".join(out)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--run-id", help="only include records from this worker run")
    ap.add_argument("--out", type=Path, default=DEFAULT_OUT, help="output Markdown path")
    ap.add_argument("--metrics", type=Path, default=DEFAULT_METRICS, help="input JSONL path")
    args = ap.parse_args()

    if not args.metrics.exists():
        print(f"error: {args.metrics} not found", file=sys.stderr)
        return 1
    records = load_records(args.metrics, args.run_id)
    if not records:
        print("error: no matching records", file=sys.stderr)
        return 1

    args.out.write_text(build_report(records, args.run_id), encoding="utf-8")
    print(f"Wrote {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
