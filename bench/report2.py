"""
Build perf_engines_run2.md and the run-2 blind review pack from bench/results/run2/*.json.

Usage (from the repo root):
    python -m bench.report2 [--out perf_engines_run2.md] [--seed 20261207]

Writes:
    perf_engines_run2.md            (repo root, gitignored via perf_*.md)
    blind_review/chapter_<key>.md   (seed-1234 output of each config, labelled A-F)
    blind_review/_key.json          (label -> config; never printed)

Run 1's pack is expected to have been moved to blind_review_run1/ first.
"""

from __future__ import annotations

import argparse
import json
import random
import re
import statistics
import string
import sys
from collections import Counter
from pathlib import Path

from app.pipeline.translator import _pinyin_density, _PINYIN_DENSITY_THRESHOLD
from app.utils.chinese_detect import is_chinese_char
from bench.common import BENCH_DIR, RESULTS_DIR, load_prepared
from bench.report import baseline_tts_seconds, fmt
from bench.run_bench2 import CONFIGS, RUN2_DIR, SEEDS
from bench.token_block import BLOCK_FILE

REPO_ROOT = BENCH_DIR.parent
BLIND_DIR = REPO_ROOT / "blind_review"
ORDER = list(CONFIGS)
BLOCK_PAIRS = {"vllm_fp8_pen_block": "vllm_fp8_pen", "vllm_awq_pen_block": "vllm_awq_pen"}
REVIEW_SEED = "1234"
REWRITE_RATIO = 2.0
SWITCH_MIN = 30

# ---------------------------------------------------------------------------
# Text checks
# ---------------------------------------------------------------------------

_PINYIN_SYLLABLES = set("""
a ai an ang ao ba bai ban bang bao bei ben beng bi bian biao bie bin bing bo bu ca cai can cang cao ce
cen ceng cha chai chan chang chao che chen cheng chi chong chou chu chua chuai chuan chuang chui chun
chuo ci cong cou cu cuan cui cun cuo da dai dan dang dao de dei den deng di dia dian diao die ding diu
dong dou du duan dui dun duo e ei en eng er fa fan fang fei fen feng fo fou fu ga gai gan gang gao ge
gei gen geng gong gou gu gua guai guan guang gui gun guo ha hai han hang hao he hei hen heng hong hou
hu hua huai huan huang hui hun huo ji jia jian jiang jiao jie jin jing jiong jiu ju juan jue jun ka kai
kan kang kao ke kei ken keng kong kou ku kua kuai kuan kuang kui kun kuo la lai lan lang lao le lei leng
li lia lian liang liao lie lin ling liu lo long lou lu luan lun luo lv lve ma mai man mang mao me mei
men meng mi mian miao mie min ming miu mo mou mu na nai nan nang nao ne nei nen neng ni nian niang niao
nie nin ning niu nong nou nu nuan nuo nv nve o ou pa pai pan pang pao pei pen peng pi pian piao pie pin
ping po pou pu qi qia qian qiang qiao qie qin qing qiong qiu qu quan que qun ran rang rao re ren reng ri
rong rou ru rua ruan rui run ruo sa sai san sang sao se sen seng sha shai shan shang shao she shei shen
sheng shi shou shu shua shuai shuan shuang shui shun shuo si song sou su suan sui sun suo ta tai tan
tang tao te teng ti tian tiao tie ting tong tou tu tuan tui tun tuo wa wai wan wang wei wen weng wo wu
xi xia xian xiang xiao xie xin xing xiong xiu xu xuan xue xun ya yan yang yao ye yi yin ying yo yong
you yu yuan yue yun za zai zan zang zao ze zei zen zeng zha zhai zhan zhang zhao zhe zhei zhen zheng
zhi zhong zhou zhu zhua zhuai zhuan zhuang zhui zhun zhuo zi zong zou zu zuan zui zun zuo
""".split())
# Pinyin syllables that are also everyday English words; they don't count
# toward a run on their own.
_ENGLISH_COLLISIONS = set("""
a an ban bang bin bo can den die ding dong dun e en er fan fang gang gen gong gun ha hang he hen ken la
lie lo long ma man me men mo o pa pan pang pen pi pie pin ping po ran rang run sang she shun song sun
tan tang tie ting tong tun wan wo ya ye yo you zen
""".split())
_WORD_RE = re.compile(r"[A-Za-z]+")


def toneless_pinyin_runs(text: str, min_len: int = 4, min_non_english: int = 3,
                         names: bool = False) -> list[str]:
    """Runs of >= min_len consecutive pinyin-syllable words (>= min_non_english not English words).

    Runs with at least two lowercase words are romanized sentences (pinyin mode).
    With ``names=True``, return instead the runs that are (nearly) all
    capitalised: adjacent names spelled one syllable per word, e.g.
    "Jia Wen Zhe Zhang Yi Feng", which is a style issue, not pinyin mode.
    """
    runs, cur = [], []

    def flush():
        if len(cur) >= min_len and sum(1 for w in cur if w.lower() not in _ENGLISH_COLLISIONS) >= min_non_english:
            lower = sum(1 for w in cur if w.islower())
            if (lower >= 2) != names:
                runs.append(" ".join(cur))

    pos = 0
    for m in _WORD_RE.finditer(text):
        gap = text[pos:m.start()]
        pos = m.end()
        w = m.group()
        # a sentence break or newline ends a run
        if cur and re.search(r"[.!?\n]", gap):
            flush()
            cur = []
        if w.lower() in _PINYIN_SYLLABLES:
            cur.append(w)
        else:
            flush()
            cur = []
    flush()
    return runs


def cjk_count(text: str) -> int:
    return sum(1 for c in text if is_chinese_char(c))


def chunk_rewrite(out: str, src: str) -> tuple[bool, str]:
    nonspace = [c for c in out if not c.isspace()]
    frac = cjk_count(out) / len(nonspace) if nonspace else 0.0
    ratio = len(out) / len(src) if src else 0.0
    if frac > 0.5:
        return True, f"{frac:.0%} CJK"
    if ratio < REWRITE_RATIO:
        return True, f"en/zh {ratio:.2f}"
    return False, ""


def repeated_sentences(text: str, times: int = 3, min_len: int = 25) -> list[tuple[str, int]]:
    sents = re.split(r"(?<=[.!?])\s+|\n+", text)
    c = Counter(s.strip().lower() for s in sents if len(s.strip()) >= min_len)
    return [(s, n) for s, n in c.items() if n >= times]


def non_ascii_profile(text: str) -> tuple[int, int, Counter]:
    """(non-ASCII chars excluding general punctuation, of which CJK, Counter of the non-CJK ones)."""
    other = Counter()
    n = cjk = 0
    for c in text:
        cp = ord(c)
        if cp < 128 or 0x2000 <= cp <= 0x206F or cp == 0xA0:
            continue
        n += 1
        if is_chinese_char(c) or 0x3000 <= cp <= 0x303F or 0xFF00 <= cp <= 0xFFEF:
            cjk += 1
        else:
            other[c] += 1
    return n, cjk, other


# ---------------------------------------------------------------------------
# Loading / aggregation
# ---------------------------------------------------------------------------

def load_results() -> dict[str, dict]:
    out = {}
    for cid in ORDER:
        p = RUN2_DIR / f"{cid}.json"
        if p.exists():
            out[cid] = json.loads(p.read_text(encoding="utf-8"))
    return out


def best_throughput(r: dict) -> tuple[str, float]:
    best = ("1", r["single"]["aggregate_tok_s"])
    for c, b in r.get("batched", {}).items():
        if b["aggregate_tok_s"] and b["aggregate_tok_s"] > best[1]:
            best = (c, b["aggregate_tok_s"])
    return best


def analyse(r: dict, prepared: list[dict]) -> dict:
    """Per-config leakage/failure/degeneration stats over all seeds."""
    src = {c["key"]: c for c in prepared}
    per_chapter: dict[str, dict] = {}
    rewrites, pinyin, toneless, loops, opus, name_runs, switches = [], [], [], [], [], [], []
    hit = empty = 0
    na_total = na_cjk = total_chars = 0
    other = Counter()
    for seed, chapters in r["by_seed"].items():
        for key, ch in chapters.items():
            q = ch["quality"]
            e = ch["english"]
            pc = per_chapter.setdefault(key, {"cjk": {}, "ratio": {}})
            pc["cjk"][seed] = q["leftover_cjk"]
            pc["ratio"][seed] = q["en_zh_ratio"]
            if q["leftover_cjk"]:
                opus.append((key, seed, q["leftover_cjk"]))
            if q["pinyin_flag"]:
                pinyin.append((key, seed, q["pinyin_density"]))
            for run in toneless_pinyin_runs(e):
                toneless.append((key, seed, run))
            for run in toneless_pinyin_runs(e, names=True):
                name_runs.append((key, seed, run))
            for s, n in repeated_sentences(e):
                loops.append((key, seed, n, s))
            hit += bool(q["hit_max_new_tokens"])
            empty += bool(q["empty"])
            for i, out in enumerate(ch["chunks"]):
                bad, why = chunk_rewrite(out, src[key]["chunks"][i])
                if bad:
                    rewrites.append((key, seed, i, why))
                longest = max((len(m) for m in _CJK_STRETCH.findall(out)), default=0)
                if longest >= SWITCH_MIN and not bad:
                    switches.append((key, seed, i, cjk_count(out)))
            n, c, o = non_ascii_profile(e)
            na_total += n
            na_cjk += c
            total_chars += len(e)
            other.update(o)
    cjk_vals = [v for pc in per_chapter.values() for v in pc["cjk"].values()]
    return {
        "per_chapter": per_chapter,
        "cjk_total": sum(cjk_vals),
        "cjk_mean_per_chapter": sum(cjk_vals) / len(cjk_vals) if cjk_vals else 0,
        "cjk_chapter_seeds_nonzero": sum(1 for v in cjk_vals if v),
        "samples": len(cjk_vals),
        "rewrites": rewrites, "switches": switches, "pinyin": pinyin, "toneless": toneless, "loops": loops, "opus": opus,
        "name_runs": name_runs,
        "hit_max": hit, "empty": empty,
        "non_ascii_rate": na_total / total_chars if total_chars else 0,
        "non_ascii_non_cjk_rate": (na_total - na_cjk) / total_chars if total_chars else 0,
        "other_chars": other,
    }


def run1_reference() -> dict:
    """Leakage of run 1's matching configs (penalty 1.0, seed 1234) for context."""
    out = {}
    for cid in ("hf_bf16_prod", "vllm_bf16", "vllm_fp8", "vllm_awq"):
        p = RESULTS_DIR / f"{cid}.json"
        if p.exists():
            r = json.loads(p.read_text(encoding="utf-8"))
            out[cid] = sum(c["quality"]["leftover_cjk"] for c in r["chapters"].values())
    return out


# ---------------------------------------------------------------------------
# Side-by-side: what the block did where unblocked output kept Chinese
# ---------------------------------------------------------------------------

_CJK_STRETCH = re.compile(r"[　-〿㐀-䶿一-鿿豈-﫿＀-￯“”]+")
_CJK_RUN = re.compile(r"[㐀-䶿一-鿿豈-﫿]+")


def _paras(text: str) -> list[str]:
    return [p.strip() for p in re.split(r"\n+", text) if p.strip()]


def _words(t: str) -> set[str]:
    return {w.lower() for w in _WORD_RE.findall(t) if len(w) > 2}


def _best_match(para: str, candidates: list[str]) -> int:
    """Index of the candidate paragraph sharing the most words with ``para``."""
    pw = _words(para)
    if not candidates:
        return 0
    return max(range(len(candidates)),
               key=lambda n: len(pw & _words(candidates[n])) / (len(pw | _words(candidates[n])) or 1))


def identical_share(results: dict) -> dict[str, tuple[int, int]]:
    """For each block config: (chapter-seeds byte-identical to its unblocked twin, total)."""
    out = {}
    for blk, base in BLOCK_PAIRS.items():
        if blk in results and base in results:
            same = tot = 0
            for seed, chs in results[blk]["by_seed"].items():
                for key, ch in chs.items():
                    tot += 1
                    same += ch["english"] == results[base]["by_seed"][seed][key]["english"]
            out[blk] = (same, tot)
    return out


def side_by_side(results: dict, prepared: list[dict], limit: int = 6) -> list[dict]:
    src_paras = {c["key"]: _paras("\n".join(c["chunks"])) for c in prepared}
    cands = []
    for blk, base in BLOCK_PAIRS.items():
        if blk not in results:
            continue
        sources = []
        if base in results:
            sources += [(f"`{base}` (run 2)", seed, results[base]["by_seed"][seed])
                        for seed in results[base]["by_seed"]]
        # Run 1 penalty-1.0 outputs, seed 1234, as extra material if run 2 leaks little
        r1 = RESULTS_DIR / f"{base.replace('_pen', '')}.json"
        if r1.exists():
            r1d = json.loads(r1.read_text(encoding="utf-8"))
            sources.append((f"`{base.replace('_pen', '')}` (run 1, penalty 1.0)", "1234",
                            {k: v for k, v in r1d["chapters"].items()}))
        for label, seed, chapters in sources:
            if seed not in results[blk]["by_seed"]:
                continue
            for key, ch in chapters.items():
                up = _paras(ch["english"])
                bp = _paras(results[blk]["by_seed"][seed][key]["english"])
                sp = src_paras[key]
                for i, para in enumerate(up):
                    for m in _CJK_RUN.finditer(para):
                        run = m.group()
                        if len(run) > 8:     # whole-sentence rewrites are covered elsewhere
                            continue
                        j = _best_match(para, bp)
                        k = next((n for n, x in enumerate(sp) if run in x), None)
                        if k is None and sp:
                            # no exact match: the paragraph sharing most characters with the run
                            k = max(range(len(sp)), key=lambda n: sum(ch in sp[n] for ch in run))
                        k = k or 0
                        lo = max(0, m.start() - 110)
                        cands.append({
                            "chapter": key, "seed": seed, "unblocked_label": label, "blocked": blk,
                            "run": run, "unblocked": ("…" if lo else "") + para[lo:m.end() + 110] + "…",
                            "blocked_text": bp[j] if bp else "", "source": sp[k] if sp else "",
                            "run2": "run 2" in label,
                        })
    # Prefer run-2 sources, then distinct terms and chapters
    cands.sort(key=lambda c: (not c["run2"], len(c["run"]) < 2))
    picked, seen_runs, seen_ch = [], set(), Counter()
    for c in cands:
        if c["run"] in seen_runs or c["blocked_text"] in seen_runs or seen_ch[c["chapter"]] >= 2:
            continue
        picked.append(c)
        seen_runs.update((c["run"], c["blocked_text"]))
        seen_ch[c["chapter"]] += 1
        if len(picked) >= limit:
            break
    return picked


def _clip(s: str, n: int = 420) -> str:
    s = s.replace("|", "\\|")
    return s if len(s) <= n else s[:n] + "…"


# ---------------------------------------------------------------------------
# Report
# ---------------------------------------------------------------------------

def build_report(results: dict, prepared: list[dict], baseline_tts_s: float | None) -> str:
    n_ch = len(prepared)
    n_chunks = sum(len(c["chunks"]) for c in prepared)
    A = {cid: analyse(r, prepared) for cid, r in results.items()}
    any_r = next(iter(results.values()))
    env = any_r["env"]
    L: list[str] = []
    w = L.append

    w("# Engine benchmark, run 2: vLLM with the production repetition penalty, plus a CJK token block\n")
    w("Translation step only (Chinese → English), Qwen 2.5 7B Instruct, on the same 10 chapters as run 1 "
      "(`perf_engines.md`). The production pipeline, worker, database and queue were not touched.\n")

    # ---- Environment
    w("## Environment\n")
    w(f"- **GPU:** {env['gpu']}, {fmt(env['vram_total_mb'])} MB; driver {env['driver']} "
      f"(CUDA {env['cuda_driver']}); {env['os']}")
    w("- **Engine versions:**")
    for v in dict.fromkeys(r["engine_version"] for r in results.values()):
        w(f"  - {v}")
    idle = [r["idle_vram_mb"] for r in results.values()]
    w(f"- **Other GPU load:** CALVIN was stopped for the run (it holds ~15 GB when loaded, which would "
      f"leave no room for vLLM's 60% reservation) and left closed afterwards. Desktop apps stayed open: "
      f"idle VRAM before each config was {fmt(min(idle))}–{fmt(max(idle))} MB. VRAM figures are "
      "whole-device readings minus that idle level (Windows can't report per-process VRAM).")
    w(f"- **Workload:** {n_ch} chapters, {n_chunks} prompts (production chunking, system prompt, OpenCC and "
      "pre-replacement rules imported from `app/`, frozen in `bench/chapters/prepared.json`). Sampling for "
      "every config: temperature 0.3, top_p 0.9, top_k 20, max_new_tokens 4096, **seeds "
      f"{', '.join(map(str, SEEDS))}** (every chunk is generated once per seed). No Opus-MT fallback or "
      "pinyin retry, so raw output is measured.")
    w("- **Passes:** the single-stream pass runs all "
      f"{n_chunks} × {len(SEEDS)} = {n_chunks * len(SEEDS)} requests one at a time; it is the concurrency-1 "
      "speed figure *and* the quality dataset for every table below. The batched passes send the same "
      f"{n_chunks * len(SEEDS)} requests at concurrency 8 and 32 (vLLM only).\n")

    w("| Config | Engine | Weights | Repetition penalty | Token block |")
    w("|---|---|---|---|---|")
    for cid, r in results.items():
        p = r["params"]
        pen = f"{p['repetition_penalty']}" + (" + no_repeat_ngram_size 6" if p.get("no_repeat_ngram_size") else "")
        w(f"| `{cid}` | {r['engine']} | {r['weights']} | {pen} | {'yes' if r['block'] else 'no'} |")
    w("")

    # ---- Token block
    w("## Token block\n")
    if BLOCK_FILE.exists():
        bf = json.loads(BLOCK_FILE.read_text(encoding="utf-8"))
        w(f"Built once from Qwen's tokenizer by `bench/token_block.py` and cached in "
          f"`bench/results/blocked_tokens.json`: **{bf['blocked_count']:,} of {bf['vocab_size']:,} token ids "
          f"blocked ({bf['blocked_count'] / bf['vocab_size']:.1%})**.\n")
        w("Each token is judged on its **raw bytes** (recovered through the byte-level BPE byte decoder), "
          "not its decoded string:\n")
        w("- Complete characters inside a token are blocked if `is_chinese_char` flags them, if they are CJK "
          "punctuation/symbols (U+3000–U+303F) or full-width forms (U+FF00–U+FFEF), or if they are pinyin "
          "tone-mark vowels (`_PINYIN_DIACRITICS`). Any other character from U+3000–U+9FFF (kana, bopomofo) "
          "is blocked too, since none of it belongs in English.")
        w("- A token that **ends mid-character** is blocked when that fragment could still become a blocked "
          "character: lead bytes E3–E9 (all of U+3000–U+9FFF), EF (U+F000–U+FFFF: CJK compatibility "
          "ideographs and full-width forms), E2 BA–BF (CJK radicals), and F0 alone or F0 A0–AF (ideograph "
          "Extension B and later, which also rules out emoji). Every character needs its lead byte, so this "
          "closes the route of assembling a CJK character from byte fragments.")
        w("- Tokens that *start* with bare continuation bytes stay allowed, because they also finish ordinary "
          "characters such as curly quotes and dashes (E2 80 xx). The C3/C4/C7 lead bytes of the tone-mark "
          "vowels are left alone too, so é and ü can still be written byte by byte. Only whole tokens "
          "containing a tone-mark vowel are blocked. Side effect: tokens like ` café` and ` résumé` are "
          "blocked as whole tokens (é is a pinyin tone-2 vowel), and the model has to spell them from "
          "smaller pieces.\n")
        w("| Reason | Token ids | Examples |")
        w("|---|---:|---|")
        for reason, n in bf["by_reason"].items():
            ex = ", ".join(f"`{e!s}`".replace("\n", "\\n") for e in bf["examples"].get(reason, [])[:4])
            w(f"| {reason} | {n:,} | {ex} |")
        w("")
        sc = bf.get("self_check", {})
        if sc:
            w(f"Tokenizer self-check: an English sample with curly quotes, dashes, ellipsis and loanwords hits "
              f"blocked ids only for {', '.join(f'`{t}`' for t in sc['english_sample_blocked_tokens']) or 'nothing'}; "
              "Chinese, CJK brackets, full-width letters and tone-marked pinyin samples all hit the block.\n")
    w("**How it's applied:** a custom vLLM logits processor (`bench/vllm_plugins/cjk_block.py`) loaded "
      "server-side with `--logits-processors cjk_block:CJKBlockProcessor`. vLLM 0.34's V2 model runner "
      "supports this natively. The processor reads the id list once at start-up and keeps a boolean vocab "
      "mask on the GPU. A request opts in with `\"vllm_xargs\": {\"cjk_block\": 1}`, and the processor sets "
      "the blocked logits to −∞ for those rows after the repetition penalty and before temperature and "
      "top-k/top-p. Nothing large travels with each request, so `logit_bias` wasn't needed.\n")
    sanity = next((r.get("sanity") for r in results.values() if r.get("sanity")), None)
    if sanity:
        w("### Sanity test\n")
        w("Run on the AWQ block server before the timed passes (seed 1234, max 400 tokens), with the "
          "block off and on for the same prompt:\n")
        for name, title in (("copy_invite", "Prompt that invites copying"),
                            ("normal_translation", "Normal translation (production prompt, first 600 chars of 34b448b7_1690)")):
            off = sanity.get(f"{name}__block_off")
            on = sanity.get(f"{name}__block_on")
            if not off:
                continue
            w(f"**{title}.** Prompt:\n")
            w("```text\n" + off["prompt"].strip()[:700] + "\n```\n")
            w(f"Block **off** ({off['cjk_chars']} CJK characters):\n")
            w("```text\n" + off["output"].strip()[:900] + "\n```\n")
            w(f"Block **on** ({on['cjk_chars']} CJK characters):\n")
            w("```text\n" + on["output"].strip()[:900] + "\n```\n")
        both = [(cid, r["sanity"]) for cid, r in results.items() if r.get("sanity")]
        w("Both block servers: " + "; ".join(
            f"`{cid}` copy prompt → {s['copy_invite__block_on']['cjk_chars']} CJK with the block "
            f"(vs {s['copy_invite__block_off']['cjk_chars']} without)" for cid, s in both) + ".\n")

    # ---- Speed
    w("## Speed and resources\n")
    w("| Config | Load (s) | VRAM after load (MB) | Single-stream decode tok/s | Mean TTFT (s) | Aggregate tok/s @1 | "
      "@8 | @32 | Δ vs. no block (@1 / @8 / @32) | Peak VRAM (MB) | GPU busy % | Power (W) |")
    w("|---|---:|---:|---:|---:|---:|---:|---:|---|---:|---:|---:|")
    for cid, r in results.items():
        s = r["single"]
        b = r.get("batched", {})
        busy = [x for x in [s["gpu"].get("gpu_busy_pct_mean")] + [x["gpu"].get("gpu_busy_pct_mean") for x in b.values()] if x is not None]
        power = [x for x in [s["gpu"].get("power_w_mean")] + [x["gpu"].get("power_w_mean") for x in b.values()] if x is not None]
        delta = "—"
        base = results.get(BLOCK_PAIRS.get(cid, ""))
        if base:
            def d(a, z):
                return f"{(a / z - 1) * 100:+.1f}%" if a and z else "—"
            delta = " / ".join([d(s["aggregate_tok_s"], base["single"]["aggregate_tok_s"])] + [
                d(b.get(c, {}).get("aggregate_tok_s"), base["batched"].get(c, {}).get("aggregate_tok_s"))
                for c in ("8", "32")])
        w(f"| `{cid}` | {fmt(r['load']['load_s'])} | {fmt(r['load']['vram_after_load_mb'])} | "
          f"{fmt(s['mean_decode_tok_s'])} | {fmt(s['mean_ttft_s'], 2)} | {fmt(s['aggregate_tok_s'])} | "
          f"{fmt(b.get('8', {}).get('aggregate_tok_s'))} | {fmt(b.get('32', {}).get('aggregate_tok_s'))} | "
          f"{delta} | {fmt(r.get('peak_vram_mb'))} | {fmt(max(busy) if busy else None)} | "
          f"{fmt(max(power) if power else None)} |")
    w("")
    w("Aggregate tok/s counts output tokens over wall time; outputs differ in length between configs, so "
      "compare the per-chapter hours below as well. GPU busy % and power are the highest per-phase mean. "
      "vLLM reserves 60% of the card (`--gpu-memory-utilization 0.6`), so its VRAM is mostly KV cache. "
      "Weights / KV cache from the vLLM logs: " + "; ".join(
          f"`{cid}` {fmt(r['load'].get('weights_mb'))} / {fmt(r['load'].get('kv_cache_mb'))} MB"
          for cid, r in results.items() if r["engine"] == "vllm") + ".\n")

    # ---- Leakage
    w("## Leakage and failures (3 seeds × 10 chapters = 30 samples per config)\n")
    w("| Config | Leftover CJK total | Mean / chapter | Chapters with CJK (of 30) = Opus-MT would fire | "
      "Chars Opus-MT would handle | Rewrite events | Mid-chunk switches to Chinese | Pinyin flags | Toneless-pinyin runs | "
      "Spaced-syllable name runs |")
    w("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for cid, a in A.items():
        w(f"| `{cid}` | {a['cjk_total']:,} | {a['cjk_mean_per_chapter']:.1f} | {a['cjk_chapter_seeds_nonzero']} | "
          f"{a['cjk_total']:,} | {len(a['rewrites'])} | {len(a['switches'])} | {len(a['pinyin'])} | {len(a['toneless'])} | "
          f"{len(a['name_runs'])} |")
    w("")
    r1 = run1_reference()
    if r1:
        w("For reference, run 1 (seed 1234 only, so out of 10 samples): " + ", ".join(
            f"`{k}` {v:,} CJK" for k, v in r1.items()) + " (the vLLM configs there used penalty 1.0).\n")
    w(f"*Rewrite event*: a chunk whose output is more than half CJK characters, or whose en/zh length ratio "
      f"is below {REWRITE_RATIO} (normal output runs about 2.8–3.3). *Mid-chunk switch*: a chunk that isn't a "
      f"rewrite event but contains an unbroken stretch of {SWITCH_MIN}+ Chinese characters (punctuation "
      "included), i.e. the model carried on in Chinese for at least a sentence. Added for this run "
      "because the rewrite test misses partial switches (see `hf_bf16_prod` below). *Pinyin flag*: tone-mark density above "
      f"{_PINYIN_DENSITY_THRESHOLD:.0%}, which would trigger production's pinyin retry. *Toneless-pinyin run*: "
      "4+ consecutive words that are all valid pinyin syllables, at least 3 of them not ordinary English "
      "words, and at least 2 lowercase (a romanized sentence). The block can't stop these. *Spaced-syllable "
      "name runs*: the same test where nearly every word is capitalised, i.e. adjacent names spelled one "
      "syllable per word (\"Jia Wen Zhe Zhang Yi Feng\" rather than \"Jia Wenzhe, Zhang Yifeng\"): a style "
      "issue, not untranslated text. *Opus-MT* fires in production whenever any CJK character survives, "
      "and it translates those characters.\n")
    for cid, a in A.items():
        items = []
        if a["rewrites"]:
            items.append("rewrites: " + "; ".join(f"{k} s{s} chunk {i} ({why})" for k, s, i, why in a["rewrites"]))
        if a["switches"]:
            items.append("switches: " + "; ".join(f"{k} s{s} chunk {i} ({n} CJK)" for k, s, i, n in a["switches"]))
        if a["pinyin"]:
            items.append("pinyin: " + "; ".join(f"{k} s{s} ({d:.1%})" for k, s, d in a["pinyin"]))
        if a["toneless"]:
            uniq = list(dict.fromkeys((k, t) for k, _, t in a["toneless"]))
            items.append("toneless pinyin: " + "; ".join(f"{k} “{t}”" for k, t in uniq[:6])
                         + (f" (+{len(uniq) - 6} more distinct)" if len(uniq) > 6 else ""))
        if a["name_runs"]:
            per_ch = Counter(k for k, _, _ in a["name_runs"])
            items.append("spaced names: " + ", ".join(f"{k} ×{n}" for k, n in per_ch.most_common()))
        if items:
            w(f"- `{cid}`: " + " — ".join(items))
    w("")

    # ---- Seed variance
    w("### Seed spread per chapter\n")
    w("Leftover CJK per seed (" + " / ".join(SEEDS_STR) + ") and en/zh ratio range across the three seeds.\n")
    keys = [c["key"] for c in prepared]
    w("| Chapter | " + " | ".join(f"`{c}`" for c in A) + " |")
    w("|---|" + "---|" * len(A))
    for k in keys:
        cells = []
        for a in A.values():
            pc = a["per_chapter"].get(k)
            if not pc:
                cells.append("—")
                continue
            c = "/".join(str(pc["cjk"].get(s, "—")) for s in SEEDS_STR)
            rs = [v for v in pc["ratio"].values() if v is not None]
            cells.append(f"{c} · {min(rs):.2f}–{max(rs):.2f}" if rs else c)
        w(f"| {k} | " + " | ".join(cells) + " |")
    w("")
    w("Per-config CJK range across chapters and seeds (min–max per chapter-seed): " + "; ".join(
        f"`{cid}` {min(v for pc in a['per_chapter'].values() for v in pc['cjk'].values())}–"
        f"{max(v for pc in a['per_chapter'].values() for v in pc['cjk'].values())}" for cid, a in A.items()) + ".\n")

    # ---- Degeneration
    w("## Degeneration checks\n")
    w("| Config | Repeated-sentence loops (3+×) | Hit max_new_tokens | Empty | Non-ASCII rate | "
      "Non-ASCII excl. CJK | Most common non-CJK non-ASCII chars |")
    w("|---|---:|---:|---:|---:|---:|---|")
    for cid, a in A.items():
        top = ", ".join(f"`{c}`×{n}" for c, n in a["other_chars"].most_common(6)) or "—"
        w(f"| `{cid}` | {len(a['loops'])} | {a['hit_max']} | {a['empty']} | {a['non_ascii_rate']:.3%} | "
          f"{a['non_ascii_non_cjk_rate']:.3%} | {top} |")
    w("")
    w("Non-ASCII rate counts characters above U+007F per output character, excluding general punctuation "
      "(curly quotes, dashes, ellipsis, U+2000–U+206F).\n")
    loops = [(cid, x) for cid, a in A.items() for x in a["loops"]]
    if loops:
        w("Repeated sentences found:\n")
        for cid, (k, s, n, sent) in loops[:12]:
            w(f"- `{cid}` {k} s{s}: {n}× “{_clip(sent, 160)}”")
        w("")

    ident = identical_share(results)
    if ident:
        w("**Does the block change output where it isn't needed?** With the same seed, a block config "
          "samples exactly like its unblocked twin until the first time the unblocked model would have "
          "picked a blocked token. Byte-identical chapter outputs: " + "; ".join(
              f"`{b}` vs `{BLOCK_PAIRS[b]}`: {s_} of {t}" for b, (s_, t) in ident.items()) +
          ". Where they differ, the divergence starts at the token the block intervened on.\n")

    sbs = side_by_side(results, prepared)
    w("### What the block produced where unblocked output kept Chinese\n")
    if not sbs:
        w("No short CJK runs (names/terms) were found in the unblocked outputs, so there's nothing to compare.\n")
    else:
        w("Short CJK runs (likely names or terms) left in an unblocked output, next to the matching paragraph "
          "from the block config with the same weights and seed. The source paragraph is the one containing "
          "that Chinese; the block paragraph is the one sharing the most words with the unblocked one.\n")
        for i, c in enumerate(sbs, 1):
            w(f"**{i}. {c['chapter']}, seed {c['seed']}: “{c['run']}”**\n")
            w(f"- Source: {_clip(c['source'], 300)}")
            w(f"- {c['unblocked_label']}: {_clip(c['unblocked'], 300)}")
            w(f"- `{c['blocked']}` (run 2): {_clip(c['blocked_text'], 420)}\n")

    # ---- Projection
    w("## Projected hours per 1,000 chapters\n")
    w("Output tokens per chapter from each config's own single-stream output (mean over 3 seeds), throughput "
      "at its best measured concurrency.\n")
    w("| Config | Best concurrency | Aggregate tok/s | Output tok/chapter | Hours / 1,000 ch | + baseline TTS |")
    w("|---|---:|---:|---:|---:|---:|")
    for cid, r in results.items():
        c, tps = best_throughput(r)
        tpc = r["single"]["output_tokens"] / (n_ch * len(SEEDS))
        hours = tpc * 1000 / tps / 3600 if tps else None
        tts = hours + baseline_tts_s * 1000 / 3600 if (hours is not None and baseline_tts_s) else None
        w(f"| `{cid}` | {c} | {fmt(tps)} | {fmt(tpc, 0)} | {fmt(hours, 2)} | {fmt(tts)} |")
    w("")
    if baseline_tts_s:
        w(f"\"+ baseline TTS\" adds {baseline_tts_s:.1f} s/chapter (Kokoro, MP3, reporting; serial, from "
          "`perf_baseline.md`). This chapter set is longer than average, so compare configs rather than "
          "reading the absolute hours as a forecast (run 1: the production config projected 25.6 h here vs "
          "22.4 h measured).\n")

    # ---- Sleep mode
    sp = RUN2_DIR / "sleep_test.json"
    w("## Side measurement: vLLM sleep mode\n")
    if sp.exists():
        s = json.loads(sp.read_text(encoding="utf-8"))
        ref = s["reference_request"]
        w(f"`vllm_awq_pen` started with `--enable-sleep-mode` (plus `VLLM_SERVER_DEV_MODE=1`, which exposes "
          f"`/sleep`, `/wake_up` and `/is_sleeping`). Awake, the server held +{fmt(s['awake_vram_mb'])} MB over "
          f"idle. Probe request: the first chunk of 34b448b7_1690 capped at 512 tokens; awake reference "
          f"{ref['decode_tok_s']} tok/s decode, TTFT {ref['ttft_s']} s.\n")
        w("| Cycle | Sleep (s) | VRAM asleep (MB over idle) | Freed (MB) | Wake (s) | VRAM awake (MB) | "
          "1st request after wake: TTFT / decode tok/s | 2nd request |")
        w("|---|---:|---:|---:|---:|---:|---|---|")
        for i, c in enumerate(s["cycles"], 1):
            f1, f2 = c["first_request_after_wake"], c["second_request_after_wake"]
            w(f"| {i} | {c['sleep_s']} | {fmt(c['asleep_vram_mb'])} | {fmt(s['awake_vram_mb'] - c['asleep_vram_mb'])} | "
              f"{c['wake_s']} | {fmt(c['awake_vram_mb'])} | {f1['ttft_s']} s / {f1['decode_tok_s']} | "
              f"{f2['ttft_s']} s / {f2['decode_tok_s']} |")
        w("")
        notes = RUN2_DIR / "sleep_notes.md"
        if notes.exists():
            w(notes.read_text(encoding="utf-8").strip() + "\n")
    else:
        w("Not run.\n")

    obs = RUN2_DIR / "observations.md"
    if obs.exists():
        w(obs.read_text(encoding="utf-8").strip() + "\n")

    missing = [c for c in ORDER if c not in results]
    w("## Skipped\n")
    w("- None. All six configs ran.\n" if not missing else "\n".join(f"- `{c}`: not run" for c in missing) + "\n")

    w("## Blind review\n")
    w(f"The new blind review pack is in `blind_review/`: one file per chapter ({n_ch} files), with the source "
      f"text and one seed-{REVIEW_SEED} output from each of the {len(results)} configs, labelled A–"
      f"{string.ascii_uppercase[len(results) - 1]} in a different random order per chapter. The key is in "
      "`blind_review/_key.json`; score before opening it. Run 1's pack and key moved to "
      "`blind_review_run1/`.\n")
    return "\n".join(L)


SEEDS_STR = [str(s) for s in SEEDS]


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
            text = results[cid]["by_seed"][REVIEW_SEED][ch["key"]]["english"].strip()
            out += [f"## Translation {label}\n", text or "_(empty)_", ""]
        (BLIND_DIR / f"chapter_{ch['key']}.md").write_text("\n".join(out), encoding="utf-8")
    (BLIND_DIR / "_key.json").write_text(json.dumps(key, indent=2), encoding="utf-8")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", type=Path, default=REPO_ROOT / "perf_engines_run2.md")
    ap.add_argument("--seed", type=int, default=20261207)
    ap.add_argument("--no-blind", action="store_true")
    a = ap.parse_args()
    results = load_results()
    if not results:
        print("no results in bench/results/run2/", file=sys.stderr)
        return 1
    prepared = load_prepared()
    a.out.write_text(build_report(results, prepared, baseline_tts_seconds()), encoding="utf-8")
    if not a.no_blind:
        write_blind_review(results, prepared, a.seed)
    print(f"Wrote {a.out}" + ("" if a.no_blind else f" and {BLIND_DIR}") + f" ({len(results)} configs)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
