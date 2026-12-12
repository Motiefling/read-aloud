"""
Condensed "differences only" view of the blind review pack.

Usage (from the repo root):
    python -m bench.make_diff_view

Reads  blind_review/chapter_*.md   (never the label key)
Writes blind_review/diff/chapter_*.md and blind_review/diff/README.md

For each chapter:
1. Translations whose whole text is identical are grouped into one variant.
2. Every variant is aligned to a reference variant paragraph by paragraph with
   a similarity-scored dynamic-programming alignment that allows gaps
   (dropped/added paragraphs) and up to 3:1 / 1:3 merges and splits.
3. Runs where every variant agrees collapse to one line. Elsewhere a numbered
   difference block groups variants by identical text and bolds the words that
   differ from the first group, with line numbers into the original file and an
   approximate pointer to the source paragraphs.

Translations are referred to only by their letters.
"""

from __future__ import annotations

import re
import sys
from difflib import SequenceMatcher
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
BLIND_DIR = REPO_ROOT / "blind_review"
OUT_DIR = BLIND_DIR / "diff"

_TRANS_HDR = re.compile(r"^## Translation ([A-Z])\s*$")
_WORD = re.compile(r"\w+", re.U)

# Alignment scoring: pairing two paragraphs earns (similarity - PAIR_BIAS);
# leaving one unpaired costs GAP. With these values two paragraphs are paired
# only when their word-level similarity is above about 0.2.
PAIR_BIAS = 0.3
GAP = -0.05
MERGE_PENALTY = 0.0
MAX_MERGE = 3


# ---------------------------------------------------------------------------
# Parsing
# ---------------------------------------------------------------------------

class Para:
    __slots__ = ("text", "line")

    def __init__(self, text: str, line: int):
        self.text = text
        self.line = line  # 1-based line number in the original file


def parse(path: Path) -> tuple[str, list[Para], dict[str, list[Para]]]:
    lines = path.read_text(encoding="utf-8").splitlines()
    title = lines[0].lstrip("# ").strip() if lines else path.stem
    source: list[Para] = []
    trans: dict[str, list[Para]] = {}
    section = None
    for n, raw in enumerate(lines, 1):
        m = _TRANS_HDR.match(raw)
        if m:
            section = m.group(1)
            trans[section] = []
            continue
        if raw.strip() == "## Source":
            section = "source"
            continue
        if section is None or not raw.strip():
            continue
        p = Para(raw.strip(), n)
        if section == "source":
            source.append(p)
        else:
            trans[section].append(p)
    return title, source, trans


# ---------------------------------------------------------------------------
# Alignment
# ---------------------------------------------------------------------------

def _words(t: str) -> list[str]:
    return [w.lower() for w in _WORD.findall(t)]


class _Sim:
    def __init__(self):
        self.cache: dict[tuple[str, str], float] = {}

    def __call__(self, a: str, b: str) -> float:
        k = (a, b)
        if k not in self.cache:
            if a == b:
                self.cache[k] = 1.0
            else:
                self.cache[k] = SequenceMatcher(None, _words(a), _words(b), autojunk=False).ratio()
        return self.cache[k]


def align(ref: list[str], var: list[str], sim: _Sim) -> list[tuple[tuple[int, ...], tuple[int, ...]]]:
    """Alignment ops (ref indices, var indices), in order. Spans are 0..MAX_MERGE long."""
    n, m = len(ref), len(var)
    NEG = float("-inf")
    best = [[NEG] * (m + 1) for _ in range(n + 1)]
    back: list[list[tuple[int, int] | None]] = [[None] * (m + 1) for _ in range(n + 1)]
    best[0][0] = 0.0
    for i in range(n + 1):
        for j in range(m + 1):
            cur = best[i][j]
            if cur == NEG:
                continue
            moves = []
            if i < n and j < m:
                moves.append((1, 1, sim(ref[i], var[j]) - PAIR_BIAS))
            if i < n:
                moves.append((1, 0, GAP))
            if j < m:
                moves.append((0, 1, GAP))
            for k in range(2, MAX_MERGE + 1):  # k:1 and 1:k merges/splits
                if i + k <= n and j < m:
                    moves.append((k, 1, sim(" ".join(ref[i:i + k]), var[j]) - PAIR_BIAS - MERGE_PENALTY))
                if i < n and j + k <= m:
                    moves.append((1, k, sim(ref[i], " ".join(var[j:j + k])) - PAIR_BIAS - MERGE_PENALTY))
            for di, dj, gain in moves:
                v = cur + gain
                if v > best[i + di][j + dj]:
                    best[i + di][j + dj] = v
                    back[i + di][j + dj] = (di, dj)
    ops = []
    i, j = n, m
    while i or j:
        di, dj = back[i][j]
        ops.append((tuple(range(i - di, i)), tuple(range(j - dj, j))))
        i, j = i - di, j - dj
    ops.reverse()
    return ops


# ---------------------------------------------------------------------------
# Rows: aligned passages across all variants
# ---------------------------------------------------------------------------

def build_rows(variants: dict[str, list[Para]], ref_key: str) -> list[dict]:
    """Each row: {"ref": [ref indices], "pos": float position, "cells": {variant: [Para] or []}}."""
    sim = _Sim()
    ref = variants[ref_key]
    ref_texts = [p.text for p in ref]
    n = len(ref)
    ops_by_var = {}
    for key, paras in variants.items():
        if key == ref_key:
            ops_by_var[key] = [((i,), (i,)) for i in range(n)]
        else:
            ops_by_var[key] = align(ref_texts, [p.text for p in paras], sim)

    # Union ref indices that any variant merged into one paragraph
    parent = list(range(n))

    def find(x):
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    for ops in ops_by_var.values():
        for r, _v in ops:
            for x in r[1:]:
                parent[find(x)] = find(r[0])
    groups: dict[int, list[int]] = {}
    for i in range(n):
        groups.setdefault(find(i), []).append(i)
    intervals = sorted(groups.values())
    interval_of = {i: k for k, iv in enumerate(intervals) for i in iv}

    rows_main = [{"ref": iv, "pos": iv[0], "cells": {k: [] for k in variants}} for iv in intervals]
    inserts: dict[int, dict] = {}  # keyed by the interval the insertion precedes

    for key, ops in ops_by_var.items():
        paras = variants[key]
        next_iv = 0
        for r, v in ops:
            if r:
                k = interval_of[r[0]]
                rows_main[k]["cells"][key].extend(paras[j] for j in v)
                next_iv = interval_of[r[-1]] + 1
            else:  # paragraph with no counterpart in the reference
                row = inserts.setdefault(next_iv, {"ref": [], "pos": next_iv - 0.5,
                                                   "cells": {kk: [] for kk in variants}})
                row["cells"][key].extend(paras[j] for j in v)

    rows = []
    for k, row in enumerate(rows_main):
        if k in inserts:
            rows.append(inserts[k])
        rows.append(row)
    if len(rows_main) in inserts:
        rows.append(inserts[len(rows_main)])
    return rows


# ---------------------------------------------------------------------------
# Rendering
# ---------------------------------------------------------------------------

def _esc(s: str) -> str:
    return re.sub(r"([\\`*_\[\]<>#|])", r"\\\1", s)


def word_diff(base: str, other: str) -> str:
    """``other`` with words that differ from ``base`` in bold; removed words shown as **[−]**."""
    a, b = base.split(), other.split()
    out = []
    for tag, _i1, _i2, j1, j2 in SequenceMatcher(None, a, b, autojunk=False).get_opcodes():
        if tag == "equal":
            out.append(_esc(" ".join(b[j1:j2])))
        elif tag == "delete":
            out.append("**[−]**")
        else:
            out.append("**" + _esc(" ".join(b[j1:j2])) + "**")
    return " ".join(x for x in out if x)


def _lines(paras: list[Para]) -> str:
    if not paras:
        return ""
    a, b = paras[0].line, paras[-1].line
    return f"{a}" if a == b else f"{a}–{b}"


def render_chapter(path: Path) -> dict:
    title, source, trans = parse(path)
    letters = sorted(trans)

    # 1. identical whole-chapter groups
    by_text: dict[str, list[str]] = {}
    for L in letters:
        by_text.setdefault("\n".join(p.text for p in trans[L]), []).append(L)
    groups = sorted(by_text.values())
    rep = {g[0]: g for g in groups}                 # representative letter -> members
    variants = {g[0]: trans[g[0]] for g in groups}
    ref_key = max(groups, key=lambda g: (len(g), -ord(g[0])))[0]
    n_ref = max(len(variants[ref_key]), 1)
    n_src = len(source)

    rows = build_rows(variants, ref_key) if len(variants) > 1 else [
        {"ref": [i], "pos": i, "cells": {ref_key: [p]}} for i, p in enumerate(variants[ref_key])]

    # Coverage check: every paragraph of every translation is in some row
    for key, paras in variants.items():
        seen = [p.line for row in rows for p in row["cells"][key]]
        assert sorted(seen) == [p.line for p in paras], f"{path.name}: paragraphs lost for {key}"

    out = [f"# {title}: differences only\n"]
    ident = [g for g in groups if len(g) > 1]
    if ident:
        for g in ident:
            names = ", ".join(g[:-1]) + f" and {g[-1]}"
            out.append(f"- **{names} are identical for the whole chapter** and are shown together below.")
    else:
        out.append("- No two translations are identical for the whole chapter.")
    out.append("- Paragraph counts: " + ", ".join(f"{L} {len(trans[L])}" for L in letters) + ".")
    out.append("- In each difference block, **bold** marks words that differ from the first group shown; "
               "**[−]** marks words that group left out. Line numbers point into "
               f"`../{path.name}`.")
    out.append("- Passages are aligned by content (fuzzy paragraph matching, allowing merged or split "
               "paragraphs), so a block can hold two paragraphs where one translation merged them.\n")

    n_blocks = 0
    agree_run = 0

    def flush_agree():
        nonlocal agree_run
        if agree_run:
            word = "paragraph" if agree_run == 1 else "paragraphs"
            out.append(f"_({agree_run} {word} identical in all translations)_\n")
            agree_run = 0

    for row in rows:
        cells = row["cells"]
        texts = {k: " ".join(p.text for p in v) for k, v in cells.items()}
        if all(cells[k] for k in variants) and len(set(texts.values())) == 1:
            agree_run += max(len(cells[ref_key]), 1)
            continue
        flush_agree()
        n_blocks += 1
        out.append(f"### Difference {n_blocks}\n")
        # group variants with identical text in this passage
        passage_groups: dict[str, list[str]] = {}
        for k in variants:
            passage_groups.setdefault(texts[k] if cells[k] else "\x00none", []).append(k)
        ordered = sorted(passage_groups.items(),
                         key=lambda kv: (kv[0] == "\x00none", -sum(len(rep[k]) for k in kv[1]), kv[1][0]))
        base = next((t for t, _ in ordered if t != "\x00none"), "")
        first = True
        for text, keys in ordered:
            members = sorted(L for k in keys for L in rep[k])
            label = ", ".join(members)
            if text == "\x00none":
                out.append(f"**{label}:** _(no corresponding paragraph)_\n")
                continue
            where = _where(members, keys, cells, trans, rep)
            body = _esc(text) if first else word_diff(base, text)
            out.append(f"**{label}:** {body}")
            out.append(f"<sub>{where}</sub>\n")
            first = False
        # approximate source pointer
        if n_src:
            refs = row["ref"] or [row["pos"]]
            lo = int(max(0, min(refs)) / n_ref * n_src)
            hi = int(min(n_ref - 1, max(refs) + 1) / n_ref * n_src)
            hi = max(lo, min(hi, lo + 2, n_src - 1))
            lo = min(lo, n_src - 1)
            src = source[lo:hi + 1]
            out.append(f"> _Approximate source (same relative position, line {_lines(src)}):_ "
                       + " ".join(_esc(p.text) for p in src) + "\n")
    flush_agree()
    (OUT_DIR / path.name).write_text("\n".join(out) + "\n", encoding="utf-8")
    return {"file": path.name, "title": title, "identical": ident, "blocks": n_blocks,
            "rows": len(rows)}


def _where(members, keys, cells, trans, rep) -> str:
    """Line numbers of this passage for every member letter.

    Letters in a whole-chapter identical group share paragraph positions, so a
    member's lines are found by paragraph index within its own translation.
    """
    parts = []
    for k in keys:
        rep_paras = trans[k]
        idx = [rep_paras.index(p) for p in cells[k]]
        for L in rep[k]:
            ps = [trans[L][i] for i in idx]
            parts.append(f"{L} line {_lines(ps)}")
    order = {L: n for n, L in enumerate(members)}
    parts.sort(key=lambda s: order[s.split()[0]])
    return "; ".join(parts)


def main() -> int:
    files = sorted(BLIND_DIR.glob("chapter_*.md"))
    if not files:
        print("no blind_review/chapter_*.md files", file=sys.stderr)
        return 1
    OUT_DIR.mkdir(exist_ok=True)
    stats = [render_chapter(f) for f in files]
    stats.sort(key=lambda s: (-s["blocks"], s["file"]))
    idx = ["# Blind review: differences only\n",
           "One file per chapter, showing only the passages where the translations differ. "
           "Sorted from most to fewest difference blocks.\n",
           "| Chapter | Identical translations | Difference blocks |",
           "|---|---|---:|"]
    for s in stats:
        ident = "; ".join(" = ".join(g) for g in s["identical"]) or "none"
        idx.append(f"| [{s['title']}]({s['file']}) | {ident} | {s['blocks']} |")
    (OUT_DIR / "README.md").write_text("\n".join(idx) + "\n", encoding="utf-8")
    for s in stats:
        print(f"{s['file']}: {s['blocks']} blocks; identical: "
              + ("; ".join(" = ".join(g) for g in s["identical"]) or "none"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
