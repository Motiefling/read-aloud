"""
Shared pieces of the engine benchmark: chapter prep, sampling params, quality checks.

Everything that shapes the prompt is imported from production so the bench
can't drift from it:

* system prompt      -> ``settings.translation.system_prompt``
* pre-replacements   -> ``app.utils.replacements.apply_pre_replacements`` with
                        each novel's live rules (read-only GET via api_client)
* OpenCC + chunking  -> ``Translator.translate_chapter`` itself, run with a
                        recording ``_generate`` that captures each chunk
* pinyin density     -> ``app.pipeline.translator._pinyin_density``
"""

from __future__ import annotations

import json
import re
from pathlib import Path

from app.config import settings
from app.pipeline.translator import Translator, _pinyin_density, _PINYIN_DENSITY_THRESHOLD
from app.utils.chinese_detect import is_chinese_char
from app.utils.replacements import apply_pre_replacements

BENCH_DIR = Path(__file__).resolve().parent
CHAPTERS_DIR = BENCH_DIR / "chapters"
RESULTS_DIR = BENCH_DIR / "results"
PREPARED_FILE = CHAPTERS_DIR / "prepared.json"

MODEL_ID = "Qwen/Qwen2.5-7B-Instruct"

# Sampling shared by every config. top_k=20 is what production gets
# implicitly from Qwen's generation_config.json (it doesn't pass top_k), so
# it is pinned explicitly here for every engine.
SEED = 1234
COMMON_SAMPLING = {"temperature": 0.3, "top_p": 0.9, "top_k": 20, "max_new_tokens": 4096}
PARAM_SETS = {
    "prod": {"repetition_penalty": 1.15, "no_repeat_ngram_size": 6},
    "clean": {"repetition_penalty": 1.0, "no_repeat_ngram_size": None},
}

# Replicas of the chunk set used for the batched-throughput runs, so that
# concurrency 32 actually has >= 32 requests to keep in flight.
BATCH_REPLICAS = 3


# ---------------------------------------------------------------------------
# Chapter prep
# ---------------------------------------------------------------------------

class _ChunkRecorder(Translator):
    """Runs production ``translate_chapter`` but records prompts instead of generating."""

    def __init__(self):
        super().__init__()
        self._model = object()      # satisfy the "model loaded" checks
        self._tokenizer = object()
        self.chunks: list[dict] = []

    def _generate(self, user_message, *, temperature=None, kind="chapter_single", chunk_index=None):
        self.chunks.append({"kind": kind, "chunk_index": chunk_index, "text": user_message})
        return "ok"  # plain English: no pinyin retry, no Opus-MT fallback


def prepare_chapters(fetch_rules) -> list[dict]:
    """Build the per-chapter prompts exactly as production would.

    ``fetch_rules(novel_id) -> (rules, hash)`` supplies pre-translation rules.
    """
    manifest = json.loads((CHAPTERS_DIR / "manifest.json").read_text(encoding="utf-8"))
    rules_cache: dict[str, tuple[list, str]] = {}
    prepared = []
    for entry in manifest:
        raw = (CHAPTERS_DIR / entry["file"]).read_text(encoding="utf-8")
        nid = entry["novel_id"]
        if nid not in rules_cache:
            rules_cache[nid] = fetch_rules(nid)
        rules, rules_hash = rules_cache[nid]
        recorder = _ChunkRecorder()
        recorder.translate_chapter(apply_pre_replacements(raw, rules))
        prepared.append({
            **entry,
            "pre_rules": len(rules),
            "pre_rules_hash": rules_hash,
            "mode": "single" if len(recorder.chunks) == 1 else "chunked",
            "chunks": [c["text"] for c in recorder.chunks],
        })
    return prepared


def load_prepared() -> list[dict]:
    return json.loads(PREPARED_FILE.read_text(encoding="utf-8"))


def messages_for(chunk_text: str) -> list[dict]:
    return [
        {"role": "system", "content": settings.translation.system_prompt},
        {"role": "user", "content": chunk_text},
    ]


def iter_requests(prepared: list[dict]):
    """Yield (chapter_key, chunk_index, text) for every chunk, in order."""
    for ch in prepared:
        for i, text in enumerate(ch["chunks"]):
            yield ch["key"], i, text


def assemble_chapter(parts: list[str], mode: str) -> str:
    """Join chunk outputs the way production does."""
    return parts[0] if mode == "single" else "\n\n".join(parts)


# ---------------------------------------------------------------------------
# Quality checks
# ---------------------------------------------------------------------------

_NON_TRANSLATION_RES = [
    ("preamble", re.compile(
        r"^\s*(here(?:'s| is)\b|sure\b|certainly\b|below is\b|the following is\b|translation\s*:|"
        r"translated text\s*:|english translation\s*:)", re.I)),
    ("refusal", re.compile(r"\b(i'?m sorry|i cannot|i can't|as an ai|i am unable)\b", re.I)),
    ("commentary", re.compile(
        r"(^|\n)\s*[\(\[]?\s*(note|translator'?s? note|tl note|explanation)\s*[:：]", re.I)),
]


def quality_metrics(english: str, zh_chars: int, hit_max: bool) -> dict:
    cjk = sum(1 for c in english if is_chinese_char(c))
    density = _pinyin_density(english)
    # Preambles and refusals only count at the very start (dialogue like
    # "I cannot be sure" is fine); translator's notes can appear anywhere.
    head = english[:300]
    flags = [name for name, rx in _NON_TRANSLATION_RES
             if rx.search(head if name in ("preamble", "refusal") else english)]
    return {
        "en_chars": len(english),
        "leftover_cjk": cjk,
        "pinyin_density": round(density, 4),
        "pinyin_flag": density > _PINYIN_DENSITY_THRESHOLD,
        "en_zh_ratio": round(len(english) / zh_chars, 2) if zh_chars else None,
        "empty": not re.search(r"[A-Za-z]", english),
        "hit_max_new_tokens": hit_max,
        "non_translation_flags": flags,
    }
