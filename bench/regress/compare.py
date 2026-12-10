"""Markdown comparison of two or more regression runs."""

from __future__ import annotations

from bench.regress.analyse import LOW_RATIO, analyse_run, load_run, save_metrics, summarize

SUMMARY_ROWS = [
    ("samples", "Chapter × seed samples"),
    ("errors", "Chapters that failed (translator raised)"),
    ("chunks", "Chunks sent (first pass, excluding retries)"),
    ("low_ratio_chunks", f"Chunks with en/zh ratio < {LOW_RATIO}"),
    ("est_dropped", "Est. paragraphs dropped (length alignment, unnumbered output)"),
    ("first_pass_missing", "Numbered paragraphs missing on first pass"),
    ("first_pass_short", "Numbered paragraphs too short on first pass"),
    ("paragraph_retries", "Single-paragraph retries"),
    ("final_short", "Final paragraphs still too short (where structure kept)"),
    ("final_short_checked", "…samples where that check could run"),
    ("leftover_cjk", "Leftover CJK characters (before the Opus-MT safety net)"),
    ("samples_with_cjk", "Samples with any leftover CJK"),
    ("switches", "Mid-chunk switches to Chinese (≥30-char CJK run)"),
    ("switch_cjk", "…CJK characters inside those chunks"),
    ("pinyin_flags", "Tone-marked pinyin flags (>1% diacritics)"),
    ("toneless_runs", "Toneless pinyin runs"),
    ("repeated", "Sentences repeated 3+ times"),
    ("char_loops", "Character loops (e.g. \"Liiii…\" 30+ times)"),
    ("para_mismatch", "Paragraph pairs with implausible length (wrong content under a number?)"),
    ("hit_max", "Samples that hit max_new_tokens"),
    ("ratio_mean", "Mean chapter en/zh ratio"),
    ("ratio_min", "Lowest chapter en/zh ratio"),
    ("seconds_total", "Translation seconds, all samples (shared GPU: not comparable)"),
]


def _cell(v) -> str:
    return "–" if v is None else str(v)


def _chapter_cov(m_by_seed: dict) -> str:
    """'2.95 (2.81–3.02)' ratio across seeds, plus problem markers."""
    ratios = [m["ratio"] for m in m_by_seed.values() if m.get("ratio") is not None]
    marks = []
    errs = sum(1 for m in m_by_seed.values() if m["error"])
    low = sum(c["low_ratio"] for m in m_by_seed.values() for c in m["chunks"])
    drops = sum(len(c.get("est_dropped", [])) for m in m_by_seed.values() for c in m["chunks"])
    miss = sum(len(c.get("first_pass_missing", [])) for m in m_by_seed.values() for c in m["chunks"])
    short = sum(m.get("final_short", 0) for m in m_by_seed.values())
    if errs:
        marks.append(f"{errs} failed")
    if low:
        marks.append(f"{low} low-ratio chunk{'s' * (low > 1)}")
    if drops:
        marks.append(f"~{drops} dropped")
    if miss:
        marks.append(f"{miss} missing→retried")
    if short:
        marks.append(f"{short} short")
    if not ratios:
        return "; ".join(marks) or "–"
    base = f"{sum(ratios) / len(ratios):.2f} ({min(ratios):.2f}–{max(ratios):.2f})"
    return base + (" · " + ", ".join(marks) if marks else "")


def build(names: list[str]) -> str:
    analyses = []
    for n in names:
        an = analyse_run(load_run(n))
        save_metrics(an)
        analyses.append(an)
    sums = [summarize(a) for a in analyses]
    out = [f"# Regression comparison: {' vs '.join(names)}", ""]
    for a in analyses:
        meta = a["meta"]
        gpu = meta.get("gpu_before", {})
        others = ", ".join(sorted({x["process"] for x in gpu.get("compute_apps", [])})) or "none listed"
        out += [f"- **{a['name']}** (`{meta['config']}`): {meta['describe']} Seeds {meta['seeds']}. "
                f"Outcome: {meta['outcome']['status']}, {meta['wall_s']:.0f} s wall. "
                f"GPU before start: {gpu.get('used_mb', '?')} MB in use ({others})."]
    out += ["", "## Summary", "", "| Metric | " + " | ".join(names) + " |",
            "|---|" + "---:|" * len(names)]
    for key, label in SUMMARY_ROWS:
        out.append(f"| {label} | " + " | ".join(_cell(s.get(key)) for s in sums) + " |")
    out += ["", "## Coverage per chapter",
            "", "Mean chapter en/zh ratio across seeds (min–max), then any problems.", "",
            "| Chapter | Source paragraphs | " + " | ".join(names) + " |",
            "|---|---:|" + "---|" * len(names)]
    keys = list(analyses[0]["chapters"])
    for key in keys:
        src_p = next(iter(analyses[0]["chapters"][key].values()))["src_paras"]
        cells = [_chapter_cov(a["chapters"].get(key, {})) for a in analyses]
        out.append(f"| {key} | {src_p} | " + " | ".join(cells) + " |")
    out += ["", "## Leftover CJK per chapter (seeds in order; before the Opus-MT safety net)", "",
            "| Chapter | " + " | ".join(names) + " |", "|---|" + "---|" * len(names)]
    for key in keys:
        cells = []
        for a in analyses:
            vals = [str(m.get("leftover_cjk", "err")) for _, m in sorted(a["chapters"].get(key, {}).items())]
            sw = sum(m.get("switches", 0) for m in a["chapters"].get(key, {}).values())
            cells.append(" / ".join(vals) + (f" ({sw} switch{'es' * (sw > 1)})" if sw else ""))
        out.append(f"| {key} | " + " | ".join(cells) + " |")
    out += ["", "## Flagged chunks", ""]
    for a in analyses:
        lines = []
        for key, seeds in a["chapters"].items():
            for seed, m in sorted(seeds.items()):
                if m["error"]:
                    lines.append(f"- {key} s{seed}: **failed**: {m['error'][:160]}")
                if m.get("char_loops"):
                    lines.append(f"- {key} s{seed}: **{m['char_loops']} character loop(s)**")
                for mm in m.get("para_mismatch", [])[:3]:
                    lines.append(f"- {key} s{seed}: paragraph length x{mm['x']}: {mm['src']!r} → {mm['out']!r}")
                for i, c in enumerate(m["chunks"]):
                    why = []
                    if c["low_ratio"]:
                        why.append(f"ratio {c['ratio']}")
                    if c.get("est_dropped"):
                        why.append(f"~{len(c['est_dropped'])} dropped (e.g. {c['est_dropped'][0]!r})")
                    if c.get("first_pass_missing"):
                        why.append(f"missing #{c['first_pass_missing']}")
                    if c["cjk"]:
                        why.append(f"{c['cjk']} CJK")
                    if why:
                        lines.append(f"- {key} s{seed} chunk {i} ({c['src_paras']}→{c['out_paras']} "
                                     f"paragraphs): " + "; ".join(why))
        out += [f"### {a['name']}", ""] + (lines or ["- none"]) + [""]
    out += ["## How to read this", "",
            f"- Ratio = English characters / Chinese characters. Chunks under {LOW_RATIO} are "
            "flagged as likely missing content.",
            "- Numbered output is checked exactly. Unnumbered output uses a length-based "
            "alignment: it catches whole paragraphs missing, not a short line folded into a "
            "neighbour, so treat \"est. dropped\" as a lower bound.",
            "- Leakage is measured on the model's output before the Opus-MT safety net (which "
            "would replace any CJK it finds), so it shows what the model actually did.",
            "- Small sample: 10 chapters × 3 seeds. Failures like switching to Chinese happen "
            "about once per few dozen chunks, so differences of one or two events are noise."]
    return "\n".join(out) + "\n"
