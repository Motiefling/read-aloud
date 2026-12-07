"""
Copy the fixed benchmark chapter set into bench/chapters/ (read-only on the source).

The picks are hard-coded so the set is identical every time this runs.
Source files are read from the worker's data dir (``<data_dir>/novels``);
nothing there is modified.

Usage (from the repo root):
    READ_ALOUD_CONFIG=config.worker.yaml python -m bench.make_chapter_set
"""

from __future__ import annotations

import json
import shutil
from pathlib import Path

from app.config import get_data_dir

BENCH_DIR = Path(__file__).resolve().parent
CHAPTERS_DIR = BENCH_DIR / "chapters"

# (novel_id, chapter_number, category, reason)
PICKS = [
    ("34b448b7-61a8-4641-a5e5-d9f35cbaa351", 1690, "typical",
     "Currently queued novel (Reborn Urban Immortal Emperor); measured in perf_baseline.md"),
    ("34b448b7-61a8-4641-a5e5-d9f35cbaa351", 1720, "typical",
     "Currently queued novel, typical length, not yet processed"),
    ("34b448b7-61a8-4641-a5e5-d9f35cbaa351", 1751, "typical",
     "Currently queued novel, typical length, not yet processed"),
    ("b1b1d396", 1018, "terminology",
     "Supreme Dan Sovereign: highest cultivation-term density of ~150 sampled chapters"),
    ("29831924", 1620, "terminology",
     "Dragon Emperor Martial God: dense cultivation terms and several named characters"),
    ("d24f6cee", 1180, "terminology",
     "Supreme Sword Emperor: cultivation terms and several named characters"),
    ("3279f104", 3885, "long",
     "Emperor of Nine Profound Heavens: 4,230 zh chars, exercises the chunked path"),
    ("207a117b", 699, "long+failure",
     "5,465 zh chars (chunked path); production Qwen failed pinyin check twice (2026-08-10)"),
    ("34b448b7-61a8-4641-a5e5-d9f35cbaa351", 1565, "failure",
     "Queued novel; production Qwen failed pinyin check twice (1.9% then 2.4%, 2026-12-05)"),
    ("e03116b8", 299, "failure",
     "Strongest Abandoned Young Master, 3,562 zh chars; production failed pinyin twice (2026-12-06)"),
]


def _resolve_novel_dir(novels_root: Path, novel_prefix: str) -> Path:
    matches = [p for p in novels_root.iterdir() if p.is_dir() and p.name.startswith(novel_prefix.split("-")[0])]
    exact = [p for p in matches if p.name == novel_prefix]
    if exact:
        return exact[0]
    if len(matches) != 1:
        raise SystemExit(f"Ambiguous or missing novel dir for {novel_prefix}: {matches}")
    return matches[0]


def main() -> None:
    novels_root = get_data_dir() / "novels"
    CHAPTERS_DIR.mkdir(parents=True, exist_ok=True)
    manifest = []
    for prefix, number, category, reason in PICKS:
        novel_dir = _resolve_novel_dir(novels_root, prefix)
        src = novel_dir / f"chapter_{number:04d}.zh.txt"
        text = src.read_text(encoding="utf-8")
        dest = CHAPTERS_DIR / f"{novel_dir.name[:8]}_{number:04d}.zh.txt"
        shutil.copyfile(src, dest)
        manifest.append({
            "key": dest.stem.replace(".zh", ""),
            "novel_id": novel_dir.name,
            "chapter_number": number,
            "zh_chars": len(text),
            "category": category,
            "reason": reason,
            "file": dest.name,
        })
        print(f"{dest.name}: {len(text)} chars ({category})")
    (CHAPTERS_DIR / "manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8",
    )
    print(f"Wrote {len(manifest)} chapters to {CHAPTERS_DIR}")


if __name__ == "__main__":
    main()
