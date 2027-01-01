"""Generate the figures used in PERF_LOG.md from saved results only.

    python docs/figures/make_figures.py

Reads bench/results/ (run 1), bench/results/run2/ (run 2) and
bench/results/regress/<run>/metrics.json (regression runs). Each figure has its own
function; a figure whose inputs are missing is skipped with a message. Colors are
the dataviz reference palette (light mode), categorical slots in fixed order.
"""

from __future__ import annotations

import json
import random
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
RESULTS = ROOT / "bench" / "results"
OUT = Path(__file__).resolve().parent

SERIES = ["#257de0", "#f47230", "#00b894"]  # slots 1-3: validated all-pairs
TEXT, TEXT_2, GRID = "#191919", "#666666", "#e5e5e5"
REF = "#9c9c9c"

plt.rcParams.update({
    "font.size": 10, "axes.edgecolor": GRID, "axes.labelcolor": TEXT_2,
    "xtick.color": TEXT_2, "ytick.color": TEXT, "axes.spines.top": False,
    "axes.spines.right": False, "axes.grid": True, "grid.color": GRID,
    "grid.linewidth": 0.8, "axes.axisbelow": True, "figure.dpi": 150,
})


def _load(path: Path) -> dict | None:
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else None


def _save(fig, name: str) -> None:
    fig.savefig(OUT / name, bbox_inches="tight", facecolor="white")
    plt.close(fig)
    print(f"wrote docs/figures/{name}")


# --------------- run 2: throughput ---------------

RUN2 = ["hf_bf16_prod", "vllm_bf16_pen", "vllm_fp8_pen", "vllm_awq_pen",
        "vllm_fp8_pen_block", "vllm_awq_pen_block"]


def fig_run2_throughput() -> None:
    rows = []
    for cid in RUN2:
        r = _load(RESULTS / "run2" / f"{cid}.json")
        if r is None:
            print(f"skip fig_run2_throughput: no run2/{cid}.json")
            return
        vals = {"1": r["single"]["aggregate_tok_s"]}
        vals.update({c: b["aggregate_tok_s"] for c, b in r.get("batched", {}).items()})
        rows.append((cid, vals))
    fig, ax = plt.subplots(figsize=(8, 4.6))
    levels = ["1", "8", "32"]
    h = 0.26
    for li, lvl in enumerate(levels):
        ys = [i + (li - 1) * h for i in range(len(rows))]
        xs = [v.get(lvl, 0) for _, v in rows]
        ax.barh(ys, xs, height=h - 0.03, color=SERIES[li], label=f"concurrency {lvl}")
        for y, x in zip(ys, xs):
            if x:
                ax.text(x + 25, y, f"{x:,.0f}", va="center", fontsize=8, color=TEXT)
    ax.set_yticks(range(len(rows)), [cid for cid, _ in rows])
    ax.invert_yaxis()
    ax.set_xlabel("output tokens per second (all requests, wall time)")
    ax.set_title("Run 2: vLLM batches 70–140× faster than production HF", loc="left", color=TEXT)
    ax.legend(frameon=False, loc="upper right")
    ax.grid(axis="y", visible=False)
    _save(fig, "run2_throughput.png")


# --------------- run 2: leakage per sample ---------------

def _strip(ax, groups: list[tuple[str, list[float]]], color_for, xlabel: str, symlog=True):
    rnd = random.Random(7)
    for i, (label, vals) in enumerate(groups):
        ys = [i + rnd.uniform(-0.18, 0.18) for _ in vals]
        ax.scatter(vals, ys, s=30, color=color_for(i), edgecolor="white", linewidth=1, zorder=3)
        total = sum(vals)
        ax.text(1.02, i, f"total {total:,.0f}", transform=ax.get_yaxis_transform(),
                va="center", fontsize=8, color=TEXT)
    ax.set_yticks(range(len(groups)), [g for g, _ in groups])
    ax.invert_yaxis()
    if symlog:
        from matplotlib.ticker import FixedLocator, FuncFormatter
        top = max((v for _, vals in groups for v in vals), default=1)
        ax.set_xscale("symlog", linthresh=1)
        ax.set_xlim(-0.3, max(10, top * 3))
        ax.xaxis.set_major_locator(FixedLocator([0, 1, 10, 100, 1000]))
        ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:,.0f}"))
    ax.set_xlabel(xlabel)
    ax.grid(axis="y", visible=False)


def fig_run2_leakage() -> None:
    groups = []
    for cid in RUN2:
        r = _load(RESULTS / "run2" / f"{cid}.json")
        if r is None:
            print("skip fig_run2_leakage")
            return
        vals = [ch["quality"]["leftover_cjk"] for seed in r["by_seed"].values() for ch in seed.values()]
        groups.append((cid, vals))
    fig, ax = plt.subplots(figsize=(8, 3.8))
    _strip(ax, groups, lambda i: SERIES[0],
           "leftover Chinese characters per chapter sample (symmetric log scale; 0 at left)")
    ax.set_title("Run 2: each dot is one chapter × seed (30 per config); the block configs never leak",
                 loc="left", color=TEXT)
    _save(fig, "run2_leakage.png")


# --------------- regression baseline (phase 0b) ---------------

REGRESS = ["hf_bf16_prod", "hf_waterlock", "vllm_awq_pen_block"]


def _regress_metrics() -> list[tuple[str, dict]] | None:
    out = []
    for name in REGRESS:
        m = _load(RESULTS / "regress" / name / "metrics.json")
        if m is None:
            print(f"skip regression figures: no regress/{name}/metrics.json")
            return None
        out.append((name, m))
    return out


def fig_regress_ratio() -> None:
    runs = _regress_metrics()
    if not runs:
        return
    fig, ax = plt.subplots(figsize=(8, 3.6))
    groups = []
    for name, m in runs:
        groups.append((name, [s["ratio"] for ch in m["chapters"].values() for s in ch.values()
                              if s.get("ratio") is not None]))
    rnd = random.Random(3)
    for i, (label, vals) in enumerate(groups):
        ys = [i + rnd.uniform(-0.18, 0.18) for _ in vals]
        ax.scatter(vals, ys, s=30, color=SERIES[i], edgecolor="white", linewidth=1, zorder=3)
        ax.text(1.01, i, f"lowest {min(vals):.2f}", transform=ax.get_yaxis_transform(),
                va="center", fontsize=8, color=TEXT)
    ax.axvline(2.3, color=REF, linewidth=1.2, linestyle="--", zorder=2)
    ax.set_ylim(-0.75, len(groups) - 0.5)  # inverted below, so row 0 ends up on top
    ax.text(2.33, -0.6, "below 2.3: likely missing content", fontsize=8, color=TEXT_2, va="center")
    ax.set_yticks(range(len(groups)), [g for g, _ in groups])
    ax.invert_yaxis()
    ax.set_xlabel("English characters per Chinese character, whole chapter")
    ax.set_title("Regression baseline: chapter length ratio, one dot per chapter × seed",
                 loc="left", color=TEXT)
    ax.grid(axis="y", visible=False)
    _save(fig, "regress_ratio.png")


def fig_regress_leakage() -> None:
    runs = _regress_metrics()
    if not runs:
        return
    groups = [(name, [s.get("leftover_cjk", 0) for ch in m["chapters"].values() for s in ch.values()
                      if s.get("ratio") is not None]) for name, m in runs]
    fig, ax = plt.subplots(figsize=(8, 3.2))
    _strip(ax, groups, lambda i: SERIES[i],
           "leftover Chinese characters per chapter sample, before the Opus-MT safety net (symlog)")
    ax.set_title("Regression baseline: leakage, one dot per chapter × seed", loc="left", color=TEXT)
    _save(fig, "regress_leakage.png")


# --------------- phase 1: compatibility layer latency ---------------

def fig_compat_latency() -> None:
    d = _load(RESULTS / "phase1" / "compat_latency.json")
    if d is None:
        print("skip fig_compat_latency: no phase1/compat_latency.json (run python -m tests.compat.smoke_real_data)")
        return
    import statistics
    routes = d["routes"]
    fig, ax = plt.subplots(figsize=(8, 3.9))
    rng = random.Random(0)
    for i, r in enumerate(routes):
        for k, (name, color, off) in enumerate((("old", SERIES[0], -0.17), ("new", SERIES[1], 0.17))):
            ys = [i + off + rng.uniform(-0.05, 0.05) for _ in r[name]]
            ax.scatter(r[name], ys, s=22, color=color, edgecolor="white", linewidth=0.8, zorder=3,
                       label=("old app (stored status)" if name == "old" else "new app (derived status)") if i == 0 else None)
            med = statistics.median(r[name])
            ax.text(max(r[name]) * 1.12, i + off, f"{med:,.0f} ms" if med >= 10 else f"{med:.1f} ms",
                    va="center", fontsize=8, color=TEXT)
    ax.set_xscale("log")
    ax.set_xlim(1, 2000)
    from matplotlib.ticker import FixedLocator, FuncFormatter, NullLocator
    ax.xaxis.set_major_locator(FixedLocator([1, 10, 100, 1000]))
    ax.xaxis.set_minor_locator(NullLocator())
    ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:,.0f}"))
    ax.set_yticks(range(len(routes)), [r["route"] for r in routes])
    ax.set_ylim(len(routes) - 0.5, -0.5)
    ax.set_xlabel("response time, ms (log scale; 7 calls each, label = median)")
    ax.set_title("Compat layer on real data: lists that derive status are 7–9× slower", loc="left", color=TEXT)
    ax.legend(frameon=False, loc="lower right", fontsize=8)
    ax.grid(axis="y", visible=False)
    _save(fig, "compat_latency.png")


# --------------- phase 2a: status speed (decision A) ---------------

def fig_status_speed() -> None:
    p1 = _load(RESULTS / "phase1" / "compat_latency.json")
    p2 = _load(RESULTS / "phase2a" / "compat_latency.json")
    if p1 is None or p2 is None:
        print("skip fig_status_speed: needs phase1/ and phase2a/compat_latency.json "
              "(python -m tests.compat.smoke_real_data --latency-json bench/results/phase2a/compat_latency.json)")
        return
    import statistics
    before = {r["route"]: r["new"] for r in p1["routes"]}
    routes = [r for r in p2["routes"] if r["route"] in before]
    series = [("old app (stored status)", SERIES[0], -0.24, lambda r: r["old"]),
              ("new app, phase 1", SERIES[1], 0.0, lambda r: before[r["route"]]),
              ("new app, phase 2a (SQL status + indexes)", SERIES[2], 0.24, lambda r: r["new"])]
    fig, ax = plt.subplots(figsize=(8, 4.4))
    rng = random.Random(0)
    for i, r in enumerate(routes):
        for k, (label, color, off, get) in enumerate(series):
            vals = get(r)
            ys = [i + off + rng.uniform(-0.04, 0.04) for _ in vals]
            ax.scatter(vals, ys, s=20, color=color, edgecolor="white", linewidth=0.8, zorder=3,
                       label=label if i == 0 else None)
            med = statistics.median(vals)
            ax.text(max(vals) * 1.12, i + off, f"{med:,.0f} ms" if med >= 10 else f"{med:.1f} ms",
                    va="center", fontsize=7.5, color=TEXT)
    ax.set_xscale("log")
    ax.set_xlim(1, 2000)
    from matplotlib.ticker import FixedLocator, FuncFormatter, NullLocator
    ax.xaxis.set_major_locator(FixedLocator([1, 10, 100, 1000]))
    ax.xaxis.set_minor_locator(NullLocator())
    ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:,.0f}"))
    ax.set_yticks(range(len(routes)), [r["route"] for r in routes])
    ax.set_ylim(len(routes) - 0.5, -0.5)
    ax.set_xlabel("response time, ms (log scale; 7 calls each, label = median)")
    ax.set_title("Computed status after decision A: from 7-9x slower to about 2x", loc="left", color=TEXT)
    ax.legend(frameon=False, loc="upper center", bbox_to_anchor=(0.4, -0.16), ncol=3, fontsize=8)
    ax.grid(axis="y", visible=False)
    _save(fig, "status_speed.png")


# --------------- phase 2a: the new translate path vs the baseline ---------------

SERIES4 = SERIES + ["#f2a600"]   # slot 4 (yellow): validated adjacent-pairs; rows are labelled, so
                                  # colour only repeats what the row label says
NEW_PATH_RUNS = [("Production", "hf_bf16_prod"), ("Alan's translator", "hf_waterlock"),
                 ("vLLM + token block", "vllm_awq_pen_block"), ("New path (phase 2a)", "new_path")]


def fig_new_path() -> None:
    runs = []
    for label, name in NEW_PATH_RUNS:
        m = _load(RESULTS / "regress" / name / "metrics.json")
        if m is None:
            print(f"skip fig_new_path: no regress/{name}/metrics.json")
            return
        runs.append((label, m))
    metrics = [("leftover_cjk", "Leftover Chinese characters", True),
               ("para_mismatch", "Misnumbered paragraphs", False),
               ("final_short", "Too-short paragraphs (dropped?)", False)]
    fig, axes = plt.subplots(1, 3, figsize=(11.5, 3.6), sharey=True, gridspec_kw={"wspace": 0.12})
    rnd = random.Random(11)
    for ax, (key, xlabel, symlog) in zip(axes, metrics):
        for i, (label, m) in enumerate(runs):
            vals = []
            for ch in m["chapters"].values():
                for smp in ch.values():
                    if smp.get("ratio") is None:
                        continue
                    v = smp.get(key, 0)
                    vals.append(len(v) if isinstance(v, list) else (v or 0))
            ys = [i + rnd.uniform(-0.18, 0.18) for _ in vals]
            ax.scatter(vals, ys, s=26, color=SERIES4[i], edgecolor="white", linewidth=1, zorder=3)
            ax.text(0.97, i - 0.32, f"total {sum(vals):,}", transform=ax.get_yaxis_transform(), ha="right",
                    va="center", fontsize=8, color=TEXT)
        if symlog:
            from matplotlib.ticker import FixedLocator, FuncFormatter
            ax.set_xscale("symlog", linthresh=1)
            ax.set_xlim(-0.3, 1500)
            ax.xaxis.set_major_locator(FixedLocator([0, 1, 10, 100]))
            ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:,.0f}"))
        else:
            ax.set_xlim(-0.5, 12)
            from matplotlib.ticker import MaxNLocator
            ax.xaxis.set_major_locator(MaxNLocator(integer=True))
        ax.set_title(xlabel, loc="left", fontsize=9.5, color=TEXT)
        ax.set_xlabel("per chapter sample", fontsize=8.5)
        ax.grid(axis="y", visible=False)
    axes[0].set_yticks(range(len(runs)), [r[0] for r in runs])
    axes[0].invert_yaxis()
    fig.suptitle("New translate path vs tonight's baseline: no leaked Chinese, no dropped paragraphs "
                 "(its 3 'misnumbered' are one separator line with no Chinese)", x=0.01, y=1.03, ha="left",
                 color=TEXT, fontsize=10.5)
    _save(fig, "new_path_vs_baseline.png")


# --------------- phase 2a: dress rehearsal ---------------

def fig_dress_rehearsal() -> None:
    d = _load(RESULTS / "phase2a" / "dress_rehearsal.json")
    if d is None:
        print("skip fig_dress_rehearsal: no phase2a/dress_rehearsal.json (python -m bench.rehearsal.dress)")
        return
    pts = [(e["t"], e["status"]) for e in d["timeline"] if e.get("status")]
    t = [p[0] for p in pts]
    translated = [sum(c.get("translated", 0) + c.get("audio_ready", 0) for c in st.values()) for _, st in pts]
    audio = [sum(c.get("audio_ready", 0) for c in st.values()) for _, st in pts]
    acquired = [sum(sum(c.values()) for c in st.values()) for _, st in pts]
    fig, ax = plt.subplots(figsize=(8, 3.6))
    for ys, color in ((acquired, REF), (translated, SERIES[0]), (audio, SERIES[1])):
        ax.step(t, ys, where="post", color=color, linewidth=2)
    ax.text(16, 20.7, "acquired (stored)", fontsize=8.5, color=TEXT)
    ax.text(106, 18.8, "translated + validated", fontsize=8.5, color=TEXT)
    ax.text(t[-1] + 4, audio[-1] - 0.3, "audio ready", va="center", fontsize=8.5, color=TEXT)
    from matplotlib.ticker import MaxNLocator
    ax.yaxis.set_major_locator(MaxNLocator(integer=True))
    vllm = next((e["t"] for e in d["timeline"] if e.get("status") and
                 sum(c.get("translated", 0) for c in e["status"].values())), None)
    ax.axvline(67, color=GRID, linewidth=1.2, zorder=1)
    ax.text(69, 2, "vLLM ready (64.6 s start)", fontsize=8, color=TEXT_2)
    ax.text(d["first_audio_s"] + 3, 0.6, f"first audio {d['first_audio_s']:.0f} s", fontsize=8, color=TEXT_2)
    ax.set_xlim(0, t[-1] + 90)
    ax.set_ylim(0, 22)
    ax.set_xlabel("seconds since the worker started")
    ax.set_ylabel("chapters (of 20)")
    ax.set_title(f"Dress rehearsal: 20 chapters end to end in {d['done_s']:.0f} s; rendering is the slow stage",
                 loc="left", color=TEXT)
    _save(fig, "dress_rehearsal.png")


# --------------- phase 2b: narration loops ---------------

def fig_render_loops() -> None:
    runs = _load(RESULTS / "phase2b" / "render_loops.json")
    if runs is None:
        print("skip fig_render_loops: no phase2b/render_loops.json (python -m bench.rehearsal.render_loops)")
        return
    import statistics

    def key(r):   # first runs predate the mode and cpu_threads fields: threads, PyTorch's default
        return (r.get("mode") or "threads", r["loops"], r.get("cpu_threads") or 0)

    configs = sorted({key(r) for r in runs}, key=lambda k: (k[0] != "threads", k[2] == 0, k[1]))

    def label(k):
        mode, n, cpu = k
        what = "1 loop" if n == 1 else f"{n} {'threads' if mode == 'threads' else 'processes'}"
        return what + (", 1 CPU thread" if cpu == 1 else ", default CPU threads")

    color = {k: SERIES[0] if k[0] == "threads" else SERIES[1] for k in configs}
    panels = [("chapters_per_min", "Chapters narrated per minute", "{:.1f}"),
              ("vram_over_idle_mb", "Extra VRAM, GB (peak over idle)", "{:.1f} GB"),
              ("gpu_busy_mean_pct", "GPU busy, % (mean of 1 s samples)", "{:.0f}%")]
    scale = {"vram_over_idle_mb": 1000}
    fig, axes = plt.subplots(1, 3, figsize=(12, 4.6), sharey=True, gridspec_kw={"wspace": 0.1})
    rnd = random.Random(5)
    for ax, (field, title, fmt) in zip(axes, panels):
        top = max(r[field] for r in runs) / scale.get(field, 1)
        for i, k in enumerate(configs):
            vals = [r[field] / scale.get(field, 1) for r in runs if key(r) == k]
            ys = [i + rnd.uniform(-0.12, 0.12) for _ in vals]
            ax.scatter(vals, ys, s=34, color=color[k], edgecolor="white", linewidth=1, zorder=3)
            text = fmt.format(statistics.mean(vals)) + (f"  n={len(vals)}" if field == "chapters_per_min" else "")
            ax.text(max(vals) + top * 0.03, i, text, va="center", fontsize=8, color=TEXT)
        ax.set_title(title, loc="left", fontsize=9.5, color=TEXT)
        ax.grid(axis="y", visible=False)
        ax.set_xlim(0, top * 1.35)
    axes[0].set_yticks(range(len(configs)), [label(k) for k in configs], fontsize=8.5)
    axes[0].invert_yaxis()
    one = statistics.mean(r["chapters_per_min"] for r in runs if r["loops"] == 1)
    best = max(configs, key=lambda k: statistics.mean(r["chapters_per_min"] for r in runs if key(r) == k))
    gain = statistics.mean(r["chapters_per_min"] for r in runs if key(r) == best) / one
    fig.suptitle(f"Narrating the same 20 chapters. Blue: loops as threads in one worker; orange: separate worker "
                 f"processes.\nThreads gain little (one Python process); {label(best).split(',')[0]} reach "
                 f"{gain:.1f}x one loop. Dots = runs.", x=0.01, y=1.06, ha="left", color=TEXT, fontsize=10.5)
    _save(fig, "render_loops.png")


# --------------- glossary (D53) ---------------

GLOSSARY_TERMS = [("梼杌", "Taowu"), ("元婴", "Nascent Soul"), ("张逸风", "Zhang Yifeng"),
                  ("张大师", "Master Zhang"), ("风大师", "Master Feng")]
GLOSSARY_RUNS = [("without the glossary", "glossary_off", REF), ("with it", "glossary_on", SERIES[0])]


def _term_hits(run: str) -> dict[str, dict[str, tuple[int, int]]] | None:
    """Per term and seed: paragraphs whose English has the fixed translation, of those with the term in Chinese."""
    raw = _load(RESULTS / "regress" / run / "raw.json")
    if raw is None:
        return None
    from opencc import OpenCC
    simplified = OpenCC("t2s").convert
    hits: dict[str, dict[str, tuple[int, int]]] = {english: {} for _, english in GLOSSARY_TERMS}
    for chapter, seeds in raw["chapters"].items():
        source = next((ROOT / "bench" / "chapters").glob(f"{chapter}*.zh.txt")).read_text(encoding="utf-8")
        source = [simplified(line) for line in source.splitlines() if line.strip()]
        for seed, sample in seeds.items():
            for zh, en in zip(source, sample["english"].split("\n"), strict=True):
                for term, english in GLOSSARY_TERMS:
                    if term in zh:
                        hit, of = hits[english].get(seed, (0, 0))
                        hits[english][seed] = (hit + (english.lower() in en.lower()), of + 1)
    return hits


def fig_glossary() -> None:
    runs = [(label, _term_hits(name), color) for label, name, color in GLOSSARY_RUNS]
    if any(hits is None for _, hits, _ in runs):
        print("skip fig_glossary: no regress/glossary_off or glossary_on")
        return
    fig, ax = plt.subplots(figsize=(8.5, 3.9))
    for i, (_, english) in enumerate(GLOSSARY_TERMS):
        for k, (label, hits, color) in enumerate(runs):
            y = i + (k - 0.5) * 0.36
            counts = list(hits[english].values())
            ax.scatter([100 * h / n for h, n in counts], [y] * len(counts), s=48, color=color, edgecolor="white",
                       linewidth=1, zorder=3, clip_on=False, label=label if i == 0 else None)
            ax.text(104, y, f"{sum(h for h, _ in counts)} of {sum(n for _, n in counts)}", va="center", fontsize=8.5,
                    color=TEXT if k else TEXT_2)
    ax.set_yticks(range(len(GLOSSARY_TERMS)), [english for _, english in GLOSSARY_TERMS])
    ax.invert_yaxis()
    ax.set_xlim(0, 100)
    ax.set_xlabel("% of the paragraphs with the term whose English has the fixed translation (one dot per seed)")
    ax.grid(axis="y", visible=False)
    ax.legend(loc="lower left", bbox_to_anchor=(0, 1.0), ncols=2, frameon=False, fontsize=9, borderaxespad=0,
              handletextpad=0.2)
    ax.set_title("Terms in the glossary come out the same way nearly every time", loc="left", color=TEXT, pad=26)
    _save(fig, "glossary_terms.png")


if __name__ == "__main__":
    for fn in (fig_run2_throughput, fig_run2_leakage, fig_regress_ratio, fig_regress_leakage, fig_compat_latency,
               fig_status_speed, fig_new_path, fig_dress_rehearsal, fig_render_loops, fig_glossary):
        fn()
