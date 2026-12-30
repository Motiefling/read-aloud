"""Run a translator's own ``translate_chapter`` over the regression chapters.

Standalone on purpose: it is executed by path, with the working directory set to
the checkout whose ``app`` package should be tested (this repo for production, a
temporary worktree for a branch). It imports only that checkout's ``app`` and
leaves the translator's code unchanged; it only listens at two boundaries:

* ``Translator._generate`` is wrapped to record every model call (message,
  keyword arguments, raw output, output token count).
* ``fallback_translate_chinese`` (the Opus-MT safety net) is replaced by a recorder
  that returns the text unchanged, so leakage is measured on what Qwen produced.
  The record shows whether the safety net would have fired, and on how many
  characters.

Usage (called by ``python -m bench.regress run``):
    python translator_run.py --chapters DIR --out FILE.json --seeds 1234 2345
"""

from __future__ import annotations

import argparse
import json
import platform
import sys
import time
import traceback
from datetime import datetime, timezone
from pathlib import Path


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--chapters", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--seeds", type=int, nargs="+", required=True)
    ap.add_argument("--label", default="")
    a = ap.parse_args()

    sys.path.insert(0, str(Path.cwd()))
    import torch
    import transformers

    import app.pipeline.translator as tr

    manifest = json.loads((a.chapters / "manifest.json").read_text(encoding="utf-8"))
    translator = tr.Translator()
    t0 = time.perf_counter()
    translator.load_model()
    load_s = time.perf_counter() - t0

    calls: list[dict] = []
    original_generate = translator._generate

    def recording_generate(user_message, *args, **kwargs):
        start = time.perf_counter()
        out = original_generate(user_message, *args, **kwargs)
        n_out = len(translator._tokenizer(out)["input_ids"])
        calls.append({
            "message": user_message,
            "kwargs": {k: v for k, v in kwargs.items() if isinstance(v, (str, int, float, type(None)))},
            "has_system_prompt": "system_prompt" in kwargs,
            "system_prompt_tail": (kwargs.get("system_prompt") or "")[-200:],
            "output": out,
            "output_tokens": n_out,
            "hit_max_new_tokens": n_out >= translator.config.max_new_tokens - 2,
            "seconds": round(time.perf_counter() - start, 2),
        })
        return out

    translator._generate = recording_generate

    fallback_hits: list[dict] = []

    def recording_fallback(text: str) -> str:
        fallback_hits.append({"cjk": sum(1 for c in text if tr.is_chinese_char(c))})
        return text

    tr.fallback_translate_chinese = recording_fallback

    result = {
        "label": a.label,
        "checkout": str(Path.cwd()),
        "translator_file": tr.__file__,
        "seeds": a.seeds,
        "started": datetime.now(timezone.utc).isoformat(),
        "env": {"torch": torch.__version__, "transformers": transformers.__version__,
                "gpu": torch.cuda.get_device_name(0) if torch.cuda.is_available() else None,
                "python": platform.python_version()},
        "load_s": round(load_s, 1),
        "chapters": {},
    }
    for entry in manifest:
        key = entry["key"]
        raw = (a.chapters / entry["file"]).read_text(encoding="utf-8")
        per_seed = {}
        for seed in a.seeds:
            transformers.set_seed(seed)
            calls.clear()
            fallback_hits.clear()
            start = time.perf_counter()
            error = None
            try:
                text = translator.translate_chapter(raw)
            except Exception as e:  # TranslationError and anything else: record, keep going
                text = None
                error = f"{type(e).__name__}: {e}"
                traceback.print_exc()
            per_seed[str(seed)] = {
                "english": text,
                "error": error,
                "seconds": round(time.perf_counter() - start, 1),
                "calls": list(calls),
                "fallback_would_fire": bool(fallback_hits),
                "fallback_cjk": fallback_hits[0]["cjk"] if fallback_hits else 0,
            }
            print(f"[{a.label}] {key} seed {seed}: {len(calls)} calls, "
                  f"{per_seed[str(seed)]['seconds']}s, error={error}", flush=True)
            a.out.write_text(json.dumps({**result, "chapters": {**result["chapters"], key: per_seed}},
                                        ensure_ascii=False, indent=1), encoding="utf-8")
        result["chapters"][key] = per_seed
    result["finished"] = datetime.now(timezone.utc).isoformat()
    a.out.write_text(json.dumps(result, ensure_ascii=False, indent=1), encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())
