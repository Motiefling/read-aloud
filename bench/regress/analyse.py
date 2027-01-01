"""Turn a regression run's raw output into metrics.

Both run kinds are normalized to one shape: per chapter, per seed, the final
English text plus the list of model calls (source chunk -> output). Metrics:

* **Coverage** (new): per chunk, source vs output paragraphs and the en/zh
  character ratio, flagged below ``LOW_RATIO``. Numbered output (the waterlock
  translator) is checked exactly: which numbered paragraphs came back missing or
  too short on the first pass, and which were still short after retries. For all
  output, a length-based alignment of source to output paragraphs estimates
  paragraphs dropped outright (it can see a whole paragraph missing, not a short
  line folded into its neighbour).
* **Leakage, pinyin, degeneration** (reused from run 2's ``bench/report2.py``):
  leftover CJK, mid-chunk switches to Chinese (a run of >= 30 CJK characters),
  tone-marked pinyin density, toneless pinyin runs, sentences repeated 3+ times.
  Added here: **character loops** (one character 30+ times in a row, or one short
  token 15+ times in a row, e.g. "Liiiii..."), which the sentence check misses.
* **Paragraph mismatches**: where the output keeps the source's paragraph structure,
  pairs whose length ratio is far outside normal (English > 8x or < 1.2x the
  Chinese, source >= 10 characters). These catch numbered output whose content
  landed under the wrong number, which a length-only completeness test passes.
"""

from __future__ import annotations

import json
import math
import re
import statistics
from pathlib import Path

from app.pipeline.translator import _PINYIN_DENSITY_THRESHOLD, _pinyin_density
from bench.common import CHAPTERS_DIR, load_prepared
from bench.regress.runner import REGRESS_DIR
from bench.report2 import (_CJK_STRETCH, SWITCH_MIN, cjk_count, repeated_sentences,
                           toneless_pinyin_runs)

LOW_RATIO = 2.3
_CHAR_LOOP = re.compile(r"(.)\1{29,}|\b(\w{1,6}[ ,.-]+)\2{14,}")
_NUMBERED = re.compile(r"^[ \t]*[\[【][ \t]*(\d+)[ \t]*[\]】][ \t]*", re.MULTILINE)


def _paras(text: str) -> list[str]:
    return [p.strip() for p in text.split("\n") if p.strip()]


def _strip_numbers(text: str) -> str:
    return _NUMBERED.sub("", text)


def _parse_numbered(output: str, count: int) -> dict[int, str]:
    """Same parsing rule as the waterlock translator (first occurrence wins)."""
    parts = _NUMBERED.split(output)
    found: dict[int, str] = {}
    for number, body in zip(parts[1::2], parts[2::2]):
        body = " ".join(line.strip() for line in body.splitlines() if line.strip())
        if 1 <= int(number) <= count and body:
            found.setdefault(int(number), body)
    return found


def looks_short(source: str, translation: str) -> bool:
    """Waterlock's own completeness test: >= 40 CJK chars but < 0.3 words per CJK char."""
    if not translation:
        return True
    zh = cjk_count(source)
    return zh >= 40 and len(translation.split()) < zh * 0.3


# --------------- loading ---------------

def load_run(name: str) -> dict:
    d = REGRESS_DIR / name
    meta = json.loads((d / "meta.json").read_text(encoding="utf-8"))
    raw = json.loads((d / "raw.json").read_text(encoding="utf-8"))
    chapters = _from_translator(raw) if meta["kind"] in ("translator", "pipeline") else _from_chunks(raw)
    return {"name": name, "meta": meta, "chapters": chapters}


_PIPELINE_ROLES = {"batch": "batch", "batch_resplit": "batch", "context_retry": "paragraph_retry", "term_retry": "paragraph_retry"}


def _role(call: dict, numbered_chapter: bool) -> str:
    """batch = numbered chunk; paragraph_retry = an unnumbered call in a chapter that is
    otherwise numbered (waterlock's single-paragraph retry); chunk = anything else
    (production's single pass passes no ``kind``, its chunks pass kind="chunk")."""
    if call.get("role") in _PIPELINE_ROLES:      # the new translate stage labels its calls
        return _PIPELINE_ROLES[call["role"]]
    if _NUMBERED.match(call["message"]):
        return "batch"
    if numbered_chapter:
        return "paragraph_retry"
    return "chunk"


def _from_translator(raw: dict) -> dict:
    out: dict[str, dict] = {}
    for key, seeds in raw["chapters"].items():
        for seed, rec in seeds.items():
            calls = rec["calls"]
            numbered = any(_NUMBERED.match(c["message"]) for c in calls)
            chunks = []
            for i, c in enumerate(calls):
                superseded = i + 1 < len(calls) and calls[i + 1]["message"] == c["message"]
                chunks.append({"src": c["message"], "out": c["output"], "role": _role(c, numbered),
                               "superseded": superseded, "hit_max": c["hit_max_new_tokens"],
                               "temperature": c["kwargs"].get("temperature")})
            out.setdefault(key, {})[seed] = {
                "english": rec["english"], "error": rec["error"], "chunks": chunks,
                "fallback_would_fire": rec["fallback_would_fire"], "seconds": rec["seconds"]}
    return out


def _from_chunks(raw: dict) -> dict:
    prepared = {c["key"]: c for c in load_prepared()}
    out: dict[str, dict] = {}
    for seed, chapters in raw["by_seed"].items():
        for key, ch in chapters.items():
            src = prepared[key]["chunks"]
            chunks = [{"src": src[i], "out": text, "role": "chunk", "superseded": False,
                       "hit_max": ch["chunk_finish"][i] == "length", "temperature": None}
                      for i, text in enumerate(ch["chunks"])]
            out.setdefault(key, {})[seed] = {
                "english": ch["english"], "error": None, "chunks": chunks,
                "fallback_would_fire": cjk_count(ch["english"]) > 0, "seconds": None}
    return out


# --------------- coverage ---------------

def align_drops(src: list[str], out: list[str], ratio: float) -> tuple[list[int], list[int]]:
    """Monotone length alignment of source paragraphs to output paragraphs.

    Returns (indices of source paragraphs matched to nothing, indices of 1:1-matched
    source paragraphs). Moves: 1-3 source -> 1 output (merge), 1 -> 2 (split),
    drop a source paragraph, or skip an extra output paragraph. Cost of a match is
    |ln(actual / expected English length)|. A drop is only chosen when folding the
    paragraph into a neighbour would leave the neighbour far too short.
    """
    a = [max(1, len(p)) for p in src]
    b = [max(1, len(p)) for p in out]
    n, m = len(a), len(b)
    INF = float("inf")
    DROP, EXTRA, MERGE, SPLIT = 1.2, 1.2, 0.3, 0.3
    cost = [[INF] * (m + 1) for _ in range(n + 1)]
    back: list[list[tuple | None]] = [[None] * (m + 1) for _ in range(n + 1)]
    cost[0][0] = 0.0

    def fit(zh: int, en: int) -> float:
        return abs(math.log(en / (ratio * zh)))

    for i in range(n + 1):
        for j in range(m + 1):
            c0 = cost[i][j]
            if c0 == INF:
                continue
            moves = []
            if i < n:
                moves.append((i + 1, j, DROP, ("drop", i)))
            if j < m:
                moves.append((i, j + 1, EXTRA, ("extra", j)))
            for k in (1, 2, 3):
                if i + k <= n and j < m:
                    moves.append((i + k, j + 1, fit(sum(a[i:i + k]), b[j]) + MERGE * (k - 1),
                                  ("match", i, k)))
            if i < n and j + 2 <= m:
                moves.append((i + 1, j + 2, fit(a[i], b[j] + b[j + 1]) + SPLIT, ("split", i)))
            for ni, nj, c, why in moves:
                if c0 + c < cost[ni][nj]:
                    cost[ni][nj] = c0 + c
                    back[ni][nj] = (i, j, why)
    drops, singles = [], []
    i, j = n, m
    while (i, j) != (0, 0):
        pi, pj, why = back[i][j]
        if why[0] == "drop":
            drops.append(why[1])
        elif why[0] == "match" and why[2] == 1:
            singles.append((why[1], j - 1))
        i, j = pi, pj
    return sorted(drops), singles


def chunk_coverage(ch: dict, ratio: float) -> dict:
    src_text = _strip_numbers(ch["src"])
    out_text = _strip_numbers(ch["out"])
    src_p, out_p = _paras(src_text), _paras(out_text)
    r = len(out_text) / len(src_text) if src_text else 0.0
    info = {"role": ch["role"], "src_paras": len(src_p), "out_paras": len(out_p),
            "ratio": round(r, 2), "low_ratio": r < LOW_RATIO, "cjk": cjk_count(ch["out"]),
            "hit_max": ch["hit_max"]}
    if ch["role"] == "batch":
        numbered = _paras(ch["src"])
        found = _parse_numbered(ch["out"], len(numbered))
        missing = [k for k in range(1, len(numbered) + 1) if k not in found]
        short = [k for k, t in found.items() if looks_short(_strip_numbers(numbered[k - 1]), t)]
        info.update(first_pass_missing=missing, first_pass_short=sorted(short))
    else:
        drops, singles = align_drops(src_p, out_p, ratio)
        info["est_dropped"] = [src_p[k][:60] for k in drops if cjk_count(src_p[k]) >= 8]
        info["est_short"] = sum(1 for si, oj in singles if looks_short(src_p[si], out_p[oj]))
    return info


def chapter_metrics(key: str, rec: dict, source: str, ratio: float) -> dict:
    e = rec["english"]
    chunks = [chunk_coverage(c, ratio) for c in rec["chunks"]
              if c["role"] in ("chunk", "batch") and not c["superseded"]]
    retries = [c for c in rec["chunks"] if c["role"] == "paragraph_retry"]
    m = {"error": rec["error"], "chunks": chunks, "paragraph_retries": len(retries),
         "fallback_would_fire": rec["fallback_would_fire"], "seconds": rec["seconds"],
         "src_paras": len(_paras(source)), "src_chars": len(source)}
    if e is None:
        return m
    switches = [c for c in rec["chunks"] if not c["superseded"]
                and max((len(s) for s in _CJK_STRETCH.findall(c["out"])), default=0) >= SWITCH_MIN]
    out_p = _paras(e)
    m.update(
        out_paras=len(out_p),
        ratio=round(len(e) / len(source), 2),
        leftover_cjk=cjk_count(e),
        switches=len(switches),
        switch_cjk=sum(cjk_count(c["out"]) for c in switches),
        pinyin_flag=_pinyin_density(e) > _PINYIN_DENSITY_THRESHOLD,
        toneless_runs=len(toneless_pinyin_runs(e)),
        repeated=len(repeated_sentences(e)),
        char_loops=len(_CHAR_LOOP.findall(e)),
        hit_max=any(c["hit_max"] for c in rec["chunks"]),
    )
    if len(out_p) == len(_paras(source)):  # paragraph structure kept: check each pair
        pairs = list(zip(_paras(source), out_p))
        m["final_short"] = sum(looks_short(s, t) for s, t in pairs)
        m["para_mismatch"] = [{"src": s[:40], "out": t[:80], "x": round(len(t) / len(s), 1)}
                              for s, t in pairs
                              if len(s) >= 10 and not (1.2 <= len(t) / len(s) <= 8)]
    return m


def analyse_run(run: dict) -> dict:
    sources = {}
    manifest = json.loads((CHAPTERS_DIR / "manifest.json").read_text(encoding="utf-8"))
    for entry in manifest:
        sources[entry["key"]] = (CHAPTERS_DIR / entry["file"]).read_text(encoding="utf-8")
    ratios = [len(r["english"]) / len(sources[k]) for k, seeds in run["chapters"].items()
              for r in seeds.values() if r["english"]]
    ratio = statistics.median(ratios) if ratios else 2.9
    per: dict[str, dict] = {}
    for key, seeds in run["chapters"].items():
        per[key] = {seed: chapter_metrics(key, rec, sources[key], ratio) for seed, rec in seeds.items()}
    return {"name": run["name"], "meta": run["meta"], "median_ratio": round(ratio, 2), "chapters": per}


def summarize(an: dict) -> dict:
    """Totals across chapters and seeds."""
    recs = [m for seeds in an["chapters"].values() for m in seeds.values()]
    ok = [m for m in recs if m.get("ratio") is not None]
    chunks = [c for m in recs for c in m["chunks"]]
    batches = [c for c in chunks if c["role"] == "batch"]
    plain = [c for c in chunks if c["role"] != "batch"]
    return {
        "samples": len(recs), "errors": sum(1 for m in recs if m["error"]),
        "chunks": len(chunks), "low_ratio_chunks": sum(c["low_ratio"] for c in chunks),
        "est_dropped": sum(len(c.get("est_dropped", [])) for c in plain),
        "first_pass_missing": sum(len(c.get("first_pass_missing", [])) for c in batches),
        "first_pass_short": sum(len(c.get("first_pass_short", [])) for c in batches),
        "batch_paragraphs": sum(c["src_paras"] for c in batches),
        "paragraph_retries": sum(m["paragraph_retries"] for m in recs),
        "final_short": sum(m.get("final_short", 0) for m in ok),
        "final_short_checked": sum(1 for m in ok if "final_short" in m),
        "leftover_cjk": sum(m["leftover_cjk"] for m in ok),
        "samples_with_cjk": sum(1 for m in ok if m["leftover_cjk"]),
        "switches": sum(m["switches"] for m in ok),
        "switch_cjk": sum(m["switch_cjk"] for m in ok),
        "pinyin_flags": sum(m["pinyin_flag"] for m in ok),
        "toneless_runs": sum(m["toneless_runs"] for m in ok),
        "repeated": sum(m["repeated"] for m in ok),
        "char_loops": sum(m["char_loops"] for m in ok),
        "para_mismatch": sum(len(m.get("para_mismatch", [])) for m in ok),
        "hit_max": sum(m["hit_max"] for m in ok),
        "ratio_mean": round(statistics.mean(m["ratio"] for m in ok), 2) if ok else None,
        "ratio_min": min((m["ratio"] for m in ok), default=None),
        "seconds_total": round(sum(m["seconds"] or 0 for m in recs), 0),
    }


def save_metrics(an: dict) -> Path:
    path = REGRESS_DIR / an["name"] / "metrics.json"
    path.write_text(json.dumps({**an, "summary": summarize(an)}, ensure_ascii=False, indent=1),
                    encoding="utf-8")
    return path
